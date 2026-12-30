import type { MaybePromise } from "../core.js";
import type { Expr, UdfOptions, BatchOptions } from "../expr.js";
import { makeList } from "./logic.js";
export function udf<A extends unknown[], R>(
  fn: (...args: A) => MaybePromise<R>,
  options: UdfOptions = {},
) {
  return (...args: { [I in keyof A]: Expr<A[I]> | A[I] }) =>
    makeList(...args)
      .map((values) => {
        if (options.skipNulls !== false && values.some((v) => v == null)) {
          return null;
        }
        return fn(...(values as A));
      }, options)
      .alias(options.name || fn.name || "udf");
}
export function batchUdf<T, R>(
  fn: (values: T[]) => MaybePromise<readonly R[]>,
  options: BatchOptions = {},
) {
  return (input: Expr<T>) => input.mapBatches(fn, options);
}
