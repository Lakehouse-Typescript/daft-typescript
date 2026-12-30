import {
  integer,
  namesOf,
  project,
  unique,
  requireColumns,
  rowsFromColumns,
  type Columns,
  type Row,
} from "../core.js";
import { Batch } from "../expr.js";
import { DataFrame } from "../frame.js";
import { scan, type Source } from "../plan.js";
import type { Table, RecordBatch } from "arrow-typescript";

export type Normalize<V> = undefined extends V
  ? Exclude<V, undefined> | null
  : V;
export type RowOf<T extends object> = {
  [K in keyof T as K extends string ? K : never]-?: Normalize<T[K]>;
};
type Cells<T extends Columns> = { [K in keyof T]: Normalize<T[K][number]> };
export function fromRows<R extends object>(
  rows: readonly R[],
): DataFrame<RowOf<R>>;
export function fromRows(
  rows: readonly object[],
  columns: readonly string[],
): DataFrame;
export function fromRows(
  input: readonly object[],
  columns?: readonly string[],
): DataFrame {
  const rows = input as readonly Row[];
  const names = unique(columns ?? namesOf(rows));
  const data = rows.map((r) => project(r, names));
  return new DataFrame(
    scan(`Rows (${data.length}) [${names.join(", ")}]`, () => data, names),
  );
}
export function fromColumns<C extends Columns>(
  columns: C,
): DataFrame<Cells<C>> {
  const names = unique(Object.keys(columns));
  const n = integer(Object.values(columns)[0]?.length ?? 0, "column length");
  if (names.some((k) => columns[k].length !== n)) {
    throw new Error("Columns must have equal lengths");
  }
  // Snapshot the inputs once. Build rows only for the requested columns and batches.
  const data = new Map(
    names.map((name) => {
      const values = columns[name];
      return [
        name,
        Array.isArray(values)
          ? values.slice()
          : Array.from({ length: n }, (_, i) => values[i]),
      ] as const;
    }),
  );
  return new DataFrame<Cells<C>>({
    label: `Rows (${n}) [${names.join(", ")}]`,
    names,
    parents: [],
    async *run(ctx, maxRows = Infinity) {
      const selected = ctx.projection ?? names;
      if (ctx.projection) {
        requireColumns(names, selected);
      }
      if (!n || ctx.schemaOnly) {
        yield new Batch(selected, [], ctx);
        return;
      }
      const inputs = selected.map((name) => data.get(name)!);
      const end = Math.min(n, maxRows);
      for (let start = 0; start < end; start += ctx.batchSize) {
        ctx.signal?.throwIfAborted();
        const stop = Math.min(start + ctx.batchSize, end);
        yield new Batch(
          selected,
          rowsFromColumns(selected, inputs, start, stop),
          ctx,
        );
      }
    },
  });
}
export function fromArrow(table: Table | RecordBatch) {
  return fromRows(
    table.toArray(),
    table.schema.fields.map((f) => f.name),
  );
}
export function fromSource(
  source: Source,
  columns?: readonly string[],
  label = "Source",
) {
  return new DataFrame(scan(label, source, columns));
}
export function range<K extends string = "id">(
  start: number,
  end?: number,
  step = 1,
  column: K = "id" as K,
): DataFrame<Record<K, number>> {
  const stop = end ?? start,
    first = end == null ? 0 : start;
  if (![first, stop, step].every(Number.isSafeInteger) || !step) {
    throw new RangeError("Expected integral bounds and a nonzero step");
  }
  const names = unique([column]);
  return new DataFrame<Record<K, number>>({
    label: "Range",
    names,
    parents: [],
    async *run(ctx, remaining = Infinity) {
      let next = first;
      const more = () =>
        remaining > 0 && (step > 0 ? next < stop : next > stop);
      if (ctx.schemaOnly || !more()) {
        yield new Batch(names, [], ctx);
        return;
      }
      while (more()) {
        ctx.signal?.throwIfAborted();
        const rows: Row[] = [];
        while (rows.length < ctx.batchSize && more()) {
          rows.push({ [column]: next });
          next += step;
          remaining--;
        }
        yield new Batch(names, rows, ctx);
      }
    },
  });
}
