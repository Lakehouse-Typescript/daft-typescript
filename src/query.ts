import {
  unique,
  type ExecutionOptions,
  type MaybePromise,
  type Row,
} from "./core.js";
import { Batch } from "./expr.js";
import { batches, scan, type Plan } from "./plan.js";

export type QueryColumns = readonly (string | { readonly name: string })[];
/** The collected rows and ordered column names of a SQL query. */
export interface QueryResult<
  R extends object = object,
  C extends QueryColumns = QueryColumns,
> {
  readonly columns: C;
  readonly rows: readonly R[];
}
export interface QueryStream<
  R extends object = object,
  C extends QueryColumns = QueryColumns,
> {
  readonly columns: C;
  readonly rows: AsyncIterable<R>;
}
export type QueryOpener<
  R extends object,
  C extends QueryColumns = QueryColumns,
> = (
  options: Pick<ExecutionOptions, "signal">,
) => MaybePromise<QueryStream<R, C>>;

function columnNames(columns: QueryColumns) {
  if (!Array.isArray(columns)) {
    throw new TypeError("Expected an array of query columns");
  }
  return unique(
    Array.from(columns, (c) => (typeof c === "string" ? c : c?.name)),
  );
}

function rowReader(names: string[]) {
  // Build the property layout once, including own keys such as __proto__.
  const shape = Object.fromEntries(names.map((name) => [name, null]));
  let positional: boolean | undefined;
  return (row: object, i: number): Row => {
    positional ??= Array.isArray(row);
    if (!row || typeof row !== "object" || Array.isArray(row) !== positional) {
      throw new TypeError(
        "Expected consistently named or positional query rows",
      );
    }
    const size = Array.isArray(row) ? row.length : Object.keys(row).length;
    if (size !== names.length) {
      throw new RangeError(`Expected one value per column in query row ${i}`);
    }
    const record: Row = { ...shape };
    for (let j = 0; j < names.length; j++) {
      const name = names[j];
      const key = positional ? j : name;
      const value = Object.hasOwn(row, key) ? (row as Row)[key] : undefined;
      if (value === undefined) {
        throw new RangeError(`Expected a value for ${name} in query row ${i}`);
      }
      record[name] = value;
    }
    return record;
  };
}

export function queryResultPlan({ columns, rows }: QueryResult): Plan {
  const names = columnNames(columns);
  if (!Array.isArray(rows)) {
    throw new TypeError("Expected an array of query rows");
  }
  const data = Array.from(rows, rowReader(names));
  return scan("Query result", () => data, names);
}

export function queryStreamPlan(open: QueryOpener<object>): Plan {
  return {
    label: "Query stream",
    parents: [],
    async *run(ctx, maxRows) {
      let pending: AsyncIterator<object> | undefined;
      try {
        const { columns, rows } = await open({ signal: ctx.signal });
        const cursor = rows[Symbol.asyncIterator]();
        pending = cursor;
        ctx.signal?.throwIfAborted();
        const names = columnNames(columns);
        if (ctx.schemaOnly) {
          yield new Batch(names, [], ctx);
          return;
        }
        const read = rowReader(names);
        async function* records() {
          for (let i = 0; ; i++) {
            ctx.signal?.throwIfAborted();
            const item = await cursor.next();
            if (item.done) {
              pending = undefined;
              return;
            }
            ctx.signal?.throwIfAborted();
            yield read(item.value, i);
          }
        }
        yield* batches(records(), ctx, names, maxRows);
      } finally {
        try {
          await pending?.return?.();
        } finally {
          ctx.signal?.throwIfAborted();
        }
      }
    },
  };
}
