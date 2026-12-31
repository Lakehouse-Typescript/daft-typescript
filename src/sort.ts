import { comparator, type Row, type SortOptions } from "./core.js";
import { Batch, refs, type Expr } from "./expr.js";
import {
  emptyBatch,
  materialize,
  slicePlan,
  split,
  type Plan,
} from "./plan.js";

function allRows(width: number, options: SortOptions) {
  const order = comparator(width, options);
  const items: { row: Row; values: unknown[] }[] = [];
  function addBatch(b: Batch, vectors: unknown[][]) {
    const read = b.rowReader();
    for (let i = 0; i < b.length; i++) {
      items.push({ row: read(i), values: vectors.map((v) => v[i]) });
    }
  }
  function rows() {
    return items.sort((a, b) => order(a.values, b.values)).map((c) => c.row);
  }
  return { addBatch, rows };
}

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
  const rowOnly = keys.every((e) => e.scope === "row" || e.scope === "literal");
  function build(n?: number): Plan {
    return {
      label: `${n == null ? "Sort" : `Top ${n}`} [${columns}]`,
      parents: [parent],
      names: parent.names,
      arrow: parent.arrow === "view" ? "typed" : parent.arrow,
      top: rowOnly && n == null ? build : undefined,
      async *run(ctx, maxRows) {
        if (ctx.schemaOnly) {
          yield await emptyBatch(parent, ctx);
          return;
        }
        // With no output fields only the page bounds matter.
        if (ctx.projection?.length === 0) {
          const page = n == null ? parent : slicePlan(parent, 0, n);
          yield* page.run(ctx, maxRows);
          return;
        }
        const sorted =
          n == null
            ? allRows(keys.length, options)
            : topRows(n, keys.length, options);
        let names = parent.names ?? [];
        let fields: Batch["arrowSchema"];
        const projection = ctx.projection
          ? [...new Set([...ctx.projection, ...uses])]
          : undefined;
        const input = { ...ctx, projection };
        // A limit must not change the batches seen by row-key callbacks.
        const source = rowOnly
          ? parent.run(input)
          : [await materialize(parent, input)];
        for await (const b of source) {
          ctx.signal?.throwIfAborted();
          names = b.names;
          fields = b.arrowSchema;
          sorted.addBatch(b, await b.vectors(keys));
        }
        ctx.signal?.throwIfAborted();
        yield* split(new Batch(names, sorted.rows(), ctx, fields), ctx);
      },
    };
  }
  return build();
}
