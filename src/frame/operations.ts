import {
  integer,
  key,
  lookupKey,
  namesOf,
  requireColumns,
  unique,
  type MaybePromise,
  type LookupKey,
  type Row,
} from "../core.js";
import { Batch, refs, type Expr } from "../expr.js";
import { batches, materialize, split, type Plan } from "../plan.js";

export function distinctPlan(parent: Plan, keys: Expr[]): Plan {
  const global = keys.some(
    (e) => e.scope === "window" || e.scope === "aggregate",
  );
  return {
    label: "Distinct",
    parents: [parent],
    names: parent.names,
    async *run(ctx) {
      const seen = new Set<LookupKey>();
      const projection =
        keys.length && ctx.projection
          ? [...new Set([...ctx.projection, ...refs(keys)])]
          : undefined;
      const input = { ...ctx, projection };
      const source =
        global && !ctx.schemaOnly
          ? [await materialize(parent, input)]
          : parent.run(input);
      for await (const b of source) {
        if (ctx.schemaOnly) {
          yield new Batch(b.names, [], ctx);
          return;
        }
        const vectors = await b.vectors(keys);
        const wholeRows = keys.length ? undefined : b.rows;
        const distinct = b.filter((i) => {
          // In a single-key lookup the enclosing tuple adds no information.
          const value = wholeRows ? wholeRows[i] : vectors[0][i];
          const k =
            vectors.length > 1
              ? key(vectors.map((v) => v[i]))
              : lookupKey(value);
          if (seen.has(k)) {
            return false;
          }
          seen.add(k);
          return true;
        }, ctx);
        yield* split(distinct, ctx);
      }
    },
  };
}
export type BatchMapper = (
  rows: Row[],
  signal?: AbortSignal,
) => MaybePromise<readonly Row[]>;
export interface MapOptions {
  columns?: string[];
  batchSize?: number;
  concurrency?: number;
}

export function mapPlan(
  parent: Plan,
  fn: BatchMapper,
  options: MapOptions,
): Plan {
  const concurrency = integer(options.concurrency ?? 1, "concurrency", 1);
  const declared = options.columns && unique(options.columns);
  return {
    label: "MapBatches",
    parents: [parent],
    names: declared,
    async *run(ctx) {
      const input = {
        ...ctx,
        schemaOnly: false,
        batchSize: integer(options.batchSize ?? ctx.batchSize, "batchSize", 1),
        projection: undefined,
      };
      let names = declared,
        sent = false;
      // A consumer may stop while later batches are still running.
      const pendingWork = concurrency > 1 ? new AbortController() : undefined;
      const signal =
        pendingWork && ctx.signal
          ? AbortSignal.any([pendingWork.signal, ctx.signal])
          : (pendingWork?.signal ?? ctx.signal);
      const queue: Promise<readonly Row[]>[] = [];
      async function* flush() {
        const rows = await queue.shift()!;
        signal?.throwIfAborted();
        if (!Array.isArray(rows)) {
          throw new Error("Batch mapper must return an array of rows");
        }
        if (!rows.length) {
          return;
        }
        names ??= unique(namesOf(rows));
        if (!options.columns) {
          requireColumns(names, namesOf(rows));
        }
        sent = true;
        yield* batches(rows, ctx, names);
      }
      try {
        for await (const b of parent.run(input)) {
          if (!b.rows.length) {
            continue;
          }
          signal?.throwIfAborted();
          const pending = Promise.resolve(fn(b.rows, signal));
          pending.catch(() => {});
          queue.push(pending);
          if (ctx.schemaOnly || queue.length >= concurrency) {
            yield* flush();
          }
        }
        while (queue.length) {
          yield* flush();
        }
        if (!sent) {
          yield new Batch(names ?? [], [], ctx);
        }
      } finally {
        if (queue.length) {
          pendingWork?.abort();
          await Promise.allSettled(queue);
        }
        ctx.signal?.throwIfAborted();
      }
    },
  };
}
