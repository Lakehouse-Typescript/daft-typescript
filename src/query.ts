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

export interface QueryVector {
  get(index: number): unknown;
}

/** Batches are consumed before requesting the next set of vectors. */
export interface QueryBatchStream<
  V extends readonly QueryVector[] = readonly QueryVector[],
  C extends QueryColumns = QueryColumns,
> {
  readonly columns: C;
  readonly batches: AsyncIterable<{
    readonly rowCount: number;
    readonly vectors: V;
  }>;
}

export type QueryBatchOpener<
  V extends readonly QueryVector[] = readonly QueryVector[],
  C extends QueryColumns = QueryColumns,
> = (
  options: Pick<ExecutionOptions, "signal">,
) => MaybePromise<QueryBatchStream<V, C>>;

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

// A cursor can be blocked in next() even after its owner requests return().
function waitForCursor<T>(
  value: T | PromiseLike<T>,
  signal?: AbortSignal,
): Promise<T> {
  const pending = Promise.resolve(value);
  if (!signal) return pending;
  if (signal.aborted) {
    void pending.catch(() => undefined);
    return Promise.reject(signal.reason);
  }
  return new Promise<T>((resolve, reject) => {
    const abort = () => reject(signal.reason);
    signal.addEventListener("abort", abort, { once: true });
    pending
      .then(resolve, reject)
      .finally(() => signal.removeEventListener("abort", abort));
  });
}

function cursorFor(source: QueryStream | QueryBatchStream) {
  return "rows" in source
    ? source.rows[Symbol.asyncIterator]()
    : source.batches[Symbol.asyncIterator]();
}

export function queryStreamPlan(
  open: QueryOpener<object> | QueryBatchOpener,
): Plan {
  return {
    label: "Query stream",
    parents: [],
    async *run(ctx, maxRows) {
      const { signal } = ctx;
      let pending: AsyncIterator<object> | undefined;
      let failed = false;
      try {
        signal?.throwIfAborted();
        const opening = Promise.resolve(open({ signal }));
        let source: QueryStream | QueryBatchStream;
        try {
          source = await waitForCursor(opening, signal);
        } catch (error) {
          // A provider can finish opening after cancellation won the race.
          if (signal?.aborted) {
            void opening
              .then((late) => cursorFor(late).return?.())
              .catch(() => undefined);
          }
          throw error;
        }
        const columnar = !("rows" in source);
        const cursor = cursorFor(source);
        pending = cursor;
        signal?.throwIfAborted();
        const names = columnNames(source.columns);
        if (ctx.schemaOnly) {
          yield new Batch(names, [], ctx);
          return;
        }
        const read = rowReader(names);
        async function* records() {
          let index = 0;
          for (;;) {
            signal?.throwIfAborted();
            const item = await waitForCursor(cursor.next(), signal);
            if (item.done) {
              pending = undefined;
              return;
            }
            signal?.throwIfAborted();
            if (!columnar) {
              yield read(item.value, index++);
              continue;
            }
            if (!("rowCount" in item.value) || !("vectors" in item.value)) {
              throw new TypeError("Expected a query batch");
            }
            const { rowCount, vectors } = item.value;
            if (
              typeof rowCount !== "number" ||
              !Number.isSafeInteger(rowCount) ||
              rowCount < 0
            ) {
              throw new RangeError(
                "Expected a nonnegative query batch row count",
              );
            }
            if (!Array.isArray(vectors) || vectors.length !== names.length) {
              throw new RangeError("Expected one vector per query column");
            }
            for (let i = 0; i < rowCount; i++) {
              signal?.throwIfAborted();
              yield read(
                vectors.map((vector: QueryVector) => vector.get(i)),
                index++,
              );
            }
          }
        }
        yield* batches(records(), ctx, names, maxRows);
      } catch (error) {
        failed = true;
        throw error;
      } finally {
        try {
          if (pending?.return) await waitForCursor(pending.return(), signal);
        } catch (error) {
          if (!failed) throw error;
        } finally {
          signal?.throwIfAborted();
        }
      }
    },
  };
}
