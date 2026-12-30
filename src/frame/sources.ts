import {
  integer,
  namesOf,
  unique,
  requireColumns,
  valueAt,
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
  // Read cells in row order once, then share the same projected scan as fromColumns.
  const data = names.map(() => new Array<unknown>(rows.length));
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    for (let j = 0; j < names.length; j++) {
      data[j][i] = valueAt(row, names[j]);
    }
  }
  return fromSnapshot(names, data, rows.length);
}
export function fromColumns<C extends Columns>(
  columns: C,
): DataFrame<Cells<C>> {
  const names = unique(Object.keys(columns));
  const n = integer(Object.values(columns)[0]?.length ?? 0, "column length");
  if (names.some((k) => columns[k].length !== n)) {
    throw new Error("Columns must have equal lengths");
  }
  const data = names.map((name) => {
    const values = columns[name];
    if (Array.isArray(values)) {
      return values.slice();
    }
    const copy = new Array<unknown>(n);
    for (let i = 0; i < n; i++) {
      copy[i] = values[i];
    }
    return copy;
  });
  return fromSnapshot<Cells<C>>(names, data, n);
}
function fromSnapshot<T extends Row>(
  names: string[],
  data: unknown[][],
  n: number,
) {
  return new DataFrame<T>({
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
      const columns = ctx.projection
        ? selected.map((name) => data[names.indexOf(name)])
        : data;
      const end = Math.min(n, maxRows);
      for (let start = 0; start < end; start += ctx.batchSize) {
        ctx.signal?.throwIfAborted();
        const stop = Math.min(start + ctx.batchSize, end);
        yield new Batch(
          selected,
          { columns, start, length: stop - start },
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
        const values: number[] = [];
        while (values.length < ctx.batchSize && more()) {
          values.push(next);
          next += step;
          remaining--;
        }
        yield new Batch(
          names,
          { columns: [values], start: 0, length: values.length },
          ctx,
        );
      }
    },
  });
}
