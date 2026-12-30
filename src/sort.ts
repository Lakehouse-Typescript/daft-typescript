import { comparator, ordering, type Row, type SortOptions } from "./core.js";
import { Batch, refs, type Expr } from "./expr.js";
import {
  batches,
  emptyBatch,
  slicePlan,
  transform,
  type Plan,
} from "./plan.js";

interface Candidate {
  row?: Row;
  values: unknown[];
  index: number;
}

function topRows(n: number, width: number, options: SortOptions) {
  const order = comparator(width, options);
  const cmp = (l: Candidate, r: Candidate) =>
    order(l.values, r.values) || l.index - r.index;
  // The root is the worst retained row. The ordinal makes equal keys stable.
  const heap: Candidate[] = [];
  const pending: Candidate[] = [];
  let values: unknown[] = [],
    start = 0;
  function add(index: number) {
    if (heap.length < n) {
      const item = { values, index };
      pending.push(item);
      values = [];
      let i = heap.length;
      while (i > 0) {
        const p = Math.floor((i - 1) / 2);
        if (cmp(heap[p], item) >= 0) {
          break;
        }
        heap[i] = heap[p];
        i = p;
      }
      heap[i] = item;
    } else if (order(values, heap[0].values) < 0) {
      // Equal keys lose to earlier rows. Reuse the evicted tuple.
      const item = heap[0];
      if (item.index < start) {
        pending.push(item);
      }
      const spare = item.values;
      item.values = values;
      values = spare;
      item.index = index;
      let i = 0;
      while (2 * i + 1 < heap.length) {
        let k = 2 * i + 1;
        if (k + 1 < heap.length && cmp(heap[k + 1], heap[k]) > 0) {
          k++;
        }
        if (cmp(heap[k], item) <= 0) {
          break;
        }
        heap[i] = heap[k];
        i = k;
      }
      heap[i] = item;
    }
  }

  function addBatch(b: Batch, vectors: unknown[][]) {
    for (let i = 0; i < b.length; i++) {
      for (let j = 0; j < vectors.length; j++) {
        values[j] = vectors[j][i];
      }
      add(start + i);
    }
    // A heap entry can change many times in one batch. Copy only its
    // final row before releasing the input columns.
    if (pending.length) {
      const read = b.rowReader();
      for (const item of pending) {
        item.row = read(item.index - start);
      }
      pending.length = 0;
    }
    start += b.length;
  }
  return { addBatch, rows: () => heap.sort(cmp).map((c) => c.row!) };
}

export function sortPlan(
  parent: Plan,
  keys: Expr[],
  options: SortOptions,
): Plan {
  const columns = keys.map((e) => e.name).join(", ");
  const uses = refs(keys);
  const sorted = transform(
    parent,
    `Sort [${columns}]`,
    async (b, ctx) => {
      const cmp = ordering(await b.vectors(keys), options);
      return new Batch(
        b.names,
        b.rows
          .map((_, i) => i)
          .sort(cmp)
          .map((i) => b.rows[i]),
        ctx,
        b.arrowSchema,
      );
    },
    { global: true, uses, preservesNames: true },
  );
  // With no output fields all rows are interchangeable. Keep just the page bounds.
  const plan: Plan = {
    ...sorted,
    run: (ctx, maxRows) =>
      ctx.projection?.length === 0
        ? parent.run(ctx, maxRows)
        : sorted.run(ctx, maxRows),
  };
  if (keys.every((e) => e.scope === "row" || e.scope === "literal")) {
    plan.top = (n) => ({
      label: `Top ${n} [${columns}]`,
      parents: [parent],
      names: parent.names,
      arrow: sorted.arrow,
      async *run(ctx, maxRows) {
        if (ctx.schemaOnly) {
          yield await emptyBatch(parent, ctx);
          return;
        }
        if (ctx.projection?.length === 0) {
          yield* slicePlan(parent, 0, n).run(ctx, maxRows);
          return;
        }
        const top = topRows(n, keys.length, options);
        let names: string[] = [];
        let fields: Batch["arrowSchema"];
        const projection = ctx.projection
          ? [...new Set([...ctx.projection, ...uses])]
          : undefined;
        for await (const b of parent.run({ ...ctx, projection })) {
          names = b.names;
          fields = b.arrowSchema;
          top.addBatch(b, await b.vectors(keys));
        }
        yield* batches(top.rows(), ctx, names, Infinity, fields);
      },
    });
  }
  return plan;
}
