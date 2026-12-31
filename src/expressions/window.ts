import { key, ordering, integer, type SortOptions } from "../core.js";
import {
  Expr,
  asExpr,
  exprs,
  refs,
  createAccumulator,
  type Column,
  type Selection,
} from "../expr.js";
import { WindowBatch, SelectedBatch } from "./batch.js";
import { rollingFrame } from "./rolling.js";
import { rollingPercentile } from "./rolling-percentile.js";
export interface WindowSpec extends SortOptions {
  partitionBy?: Selection;
  orderBy?: Selection;
  /** Inclusive relative row bounds. null means an unbounded end. */
  rows?: readonly [number | null, number | null];
}

export function over<T>(
  expr: Expr<T>,
  spec: WindowSpec,
  percentile?: { input: Expr; fraction: number },
): Expr<T> {
  if (expr.scope !== "aggregate") {
    throw new Error("over() requires an aggregate");
  }
  const bounds = spec.rows;
  if (
    bounds !== undefined &&
    (!Array.isArray(bounds) ||
      bounds.length !== 2 ||
      ![bounds[0], bounds[1]].every(
        (x) => x === null || Number.isSafeInteger(x),
      ) ||
      (bounds[0] ?? -Infinity) > (bounds[1] ?? Infinity))
  ) {
    throw new RangeError("Invalid window bounds");
  }
  const reducer = expr.reducer;
  const quantile =
    reducer?.op === "median" && !reducer.create
      ? { input: reducer.input, fraction: 0.5 }
      : percentile;
  return windowExpr(expr.name, expr.refs, spec, async (b) => {
    if (!bounds || (bounds[0] === null && bounds[1] === null)) {
      return b.vector(expr);
    }
    const [lower, upper] = bounds;
    const n = b.length;
    const endAt = (i: number) =>
      upper === null ? n : Math.min(n, Math.max(0, i + upper + 1));
    const input = quantile?.input ?? reducer?.input;
    const values = input && (await b.vector(input));
    const select =
      values &&
      (quantile
        ? rollingPercentile(values, quantile.fraction, endAt(n - 1))
        : rollingFrame(reducer, values, lower, upper));
    // Growing frames append each input once. Lists need independent snapshots.
    const running =
      lower === null &&
      reducer &&
      reducer.op !== "list" &&
      reducer.op !== "median"
        ? createAccumulator(reducer)
        : undefined;
    let cursor = 0;
    const result: unknown[] = [];
    for (let i = 0; i < n; i++) {
      b.ctx.signal?.throwIfAborted();
      const start = lower === null ? 0 : Math.max(0, i + lower);
      const end = endAt(i);
      if (select) {
        result.push(select(start, end));
      } else if (reducer && values) {
        const state = running ?? createAccumulator(reducer);
        if (!running) {
          cursor = start;
        }
        while (cursor < end) {
          state.add(values[cursor++]);
        }
        result.push(state.finish());
      } else {
        result.push((await b.frame(start, end).eval(expr))[0]);
      }
    }
    return result;
  });
}
function windowExpr<T>(
  name: string,
  columns: string[],
  spec: WindowSpec,
  fn: (
    b: WindowBatch,
    compare: (a: number, b: number) => number,
  ) => Promise<unknown[]>,
): Expr<T> {
  const groups = exprs([spec.partitionBy ?? []]),
    orders = exprs([spec.orderBy ?? []]);
  if (
    [...groups, ...orders].some(
      (e) => e.scope === "aggregate" || e.scope === "window",
    )
  ) {
    throw new Error("Window keys require row expressions");
  }
  const window: Expr<T> = new Expr<T>(
    name,
    [...columns, ...refs([...groups, ...orders])],
    "window",
    async (b): Promise<unknown[]> => {
      if (b instanceof SelectedBatch) {
        const values = await b.source.eval(window);
        return b.indices.map((i) => values[i]);
      }
      const keys = await b.vectors(groups),
        cmp = ordering(await b.vectors(orders), spec);
      const partitions = new Map<string, number[]>();
      for (let i = 0; i < b.rows.length; i++) {
        const k = key(keys.map((v) => v[i]));
        if (!partitions.has(k)) {
          partitions.set(k, []);
        }
        partitions.get(k)!.push(i);
      }
      const output = new Array<unknown>(b.rows.length);
      for (const ids of partitions.values()) {
        ids.sort(cmp);
        const values = await fn(new WindowBatch(b, ids), (i, j) =>
          cmp(ids[i], ids[j]),
        );
        ids.forEach((id, i) => {
          output[id] = values[i];
        });
      }
      return output;
    },
  );
  return window;
}
function ranked(kind: "row_number" | "rank" | "dense_rank") {
  return {
    over: (spec: WindowSpec = {}) =>
      windowExpr<number>(kind, [], spec, async (b, cmp) => {
        let n = 1;
        return b.rows.map((_, i) => {
          if (i && cmp(i - 1, i)) {
            n = kind === "dense_rank" ? n + 1 : i + 1;
          }
          return kind === "row_number" ? i + 1 : n;
        });
      }),
  };
}
export const rowNumber = () => ranked("row_number"),
  rank = () => ranked("rank"),
  denseRank = () => ranked("dense_rank");
function shift(input: Column, offset: number, fallback: unknown) {
  const e = asExpr(input);
  return {
    over: (spec: WindowSpec = {}) =>
      windowExpr(e.name, e.refs, spec, async (b) => {
        const values = await b.vector(e);
        return values.map((_, i) =>
          i + offset < 0 || i + offset >= values.length
            ? fallback
            : values[i + offset],
        );
      }),
  };
}
export const lag = (input: Column, offset = 1, fallback: unknown = null) =>
  shift(input, -integer(offset, "offset"), fallback);
export const lead = (input: Column, offset = 1, fallback: unknown = null) =>
  shift(input, integer(offset, "offset"), fallback);
