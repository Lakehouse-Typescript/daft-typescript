import type { MaybePromise } from "../core.js";
import type { Expr, UdfInput, UdfOptions, BatchOptions } from "../expr.js";
import { makeList } from "./logic.js";

type Inputs<A extends unknown[], Skip extends boolean> = {
  [I in keyof A]: UdfInput<A[I], Skip>;
};

export function udf<A extends unknown[], R, Skip extends boolean = true>(
  fn: (...args: Inputs<A, Skip>) => MaybePromise<R>,
  options: UdfOptions<Skip> = {},
) {
  return (...args: { [I in keyof A]: Expr<A[I]> | A[I] }) =>
    makeList(...args)
      .map(
        (values) => {
          if (options.skipNulls !== false && values.some((v) => v == null)) {
            return null;
          }
          return fn(...(values as Inputs<A, Skip>));
        },
        { ...options, skipNulls: true },
      )
      .alias(options.name || fn.name || "udf");
}

export function batchUdf<T, R, Skip extends boolean = true>(
  fn: (values: UdfInput<T, Skip>[]) => MaybePromise<readonly R[]>,
  options: BatchOptions<Skip> = {},
) {
  return (input: Expr<T>) => input.mapBatches(fn, options);
}
