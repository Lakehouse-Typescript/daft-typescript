import { comparator, ordering, type Row, type SortOptions } from "./core.js";
import { Batch, refs, type Expr } from "./expr.js";
import {
  batches,
  schemaNames,
  slicePlan,
  transform,
  type Plan,
} from "./plan.js";

interface Candidate {
  row: Row;
  values: unknown[];
  index: number;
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
      async *run(ctx, maxRows) {
        if (ctx.schemaOnly) {
          yield new Batch(await schemaNames(parent, ctx), [], ctx);
          return;
        }
        if (ctx.projection?.length === 0) {
          yield* slicePlan(parent, 0, n).run(ctx, maxRows);
          return;
        }
        const order = comparator(keys.length, options);
        const cmp = (l: Candidate, r: Candidate) =>
          order(l.values, r.values) || l.index - r.index;
        // The root is the worst retained row. The ordinal makes equal keys stable.
        const heap: Candidate[] = [];
        function add(item: Candidate) {
          if (heap.length < n) {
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
          } else if (cmp(item, heap[0]) < 0) {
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
        let names: string[] = [],
          index = 0;
        const projection = ctx.projection
          ? [...new Set([...ctx.projection, ...uses])]
          : undefined;
        for await (const b of parent.run({ ...ctx, projection })) {
          names = b.names;
          const vectors = await b.vectors(keys);
          b.rows.forEach((row, i) =>
            add({ row, values: vectors.map((v) => v[i]), index: index++ }),
          );
        }
        yield* batches(
          heap.sort(cmp).map((c) => c.row),
          ctx,
          names,
        );
      },
    });
  }
  return plan;
}
