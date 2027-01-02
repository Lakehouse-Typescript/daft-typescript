import {
  bool,
  compare,
  concurrent,
  equal,
  integer,
  key,
  listValue,
  numberValue,
  type MaybePromise,
  type Row,
  type OnError,
} from "./core.js";
import { Accumulator, type Reduction } from "./aggregate.js";
import { mediaNamespaces } from "./modalities.js";
import type { Batch } from "./expressions/batch.js";
import {
  arithmetic,
  castValue,
  strMethods,
  listMethods,
  dtMethods,
  type CastType,
} from "./expressions/values.js";
import { over, lag, lead, type WindowSpec } from "./expressions/window.js";
import {
  coalesce,
  combine,
  conditional,
  fallback,
  logical,
} from "./expressions/logic.js";

export { Batch } from "./expressions/batch.js";
export { arithmetic, type CastType } from "./expressions/values.js";
export { lag, lead, type WindowSpec };
export { rowNumber, rank, denseRank } from "./expressions/window.js";
export {
  coalesce,
  makeList,
  concatStr,
  struct,
  when,
} from "./expressions/logic.js";
export type Column = string | Expr;
export type Selection = Column | readonly Column[];
export type Scope = "literal" | "row" | "aggregate" | "window";
type Evaluator = (batch: Batch) => MaybePromise<unknown[]>;
// A runtime boolean can opt into nulls, even when its value is unknown here.
export type UdfInput<T, Skip extends boolean> =
  T | (false extends Skip ? null : never);

export interface UdfOptions<Skip extends boolean = boolean> {
  onError?: OnError;
  concurrency?: number;
  skipNulls?: Skip;
  name?: string;
}
export interface BatchOptions<
  Skip extends boolean = boolean,
> extends UdfOptions<Skip> {
  batchSize?: number;
}
export function asExpr(colOrName: Column) {
  return typeof colOrName === "string" ? col(colOrName) : colOrName;
}
export function exprs(items: readonly Selection[]) {
  return items
    .flatMap((s) => (typeof s === "string" || s instanceof Expr ? [s] : [...s]))
    .map(asExpr);
}
export function literal(value: unknown): Expr {
  return value instanceof Expr ? value : lit(value);
}
export function refs(inputs: Expr[]) {
  return [...new Set(inputs.flatMap((e) => e.refs))];
}
export function rowKeys(expressions: Expr[]) {
  if (
    expressions.some((e) => e.scope === "aggregate" || e.scope === "window")
  ) {
    throw new Error("Expected row expressions for keys");
  }
  return expressions;
}
export interface Reducer {
  input: Expr;
  op: Reduction;
  ddof: number;
  fraction?: number;
  create?: () => Pick<Accumulator, "add" | "finish">;
}

export function createAccumulator(r: Reducer) {
  return r.create?.() ?? new Accumulator(r.op, r.ddof, r.fraction);
}

export function reduction(reducer: Reducer) {
  const { input, ddof } = reducer;
  integer(ddof, "ddof");
  if (input.scope === "aggregate" || input.scope === "window") {
    throw new Error("Nested aggregate or window function");
  }
  return new Expr(
    input.name,
    input.refs,
    "aggregate",
    async (b) => {
      const state = createAccumulator(reducer);
      for (const value of await b.vector(input)) {
        state.add(value);
      }
      return [state.finish()];
    },
    reducer,
  );
}

export class Expr<T = unknown> {
  constructor(
    readonly name: string,
    readonly refs: string[],
    readonly scope: Scope,
    readonly evaluate: Evaluator,
    readonly reducer?: Reducer,
    // Only direct references and aliases retain the input Arrow field.
    readonly sourceColumn?: string,
  ) {}
  alias(name: string): Expr<T> {
    return new Expr<T>(
      name,
      this.refs,
      this.scope,
      (b) => b.eval(this),
      this.reducer,
      this.sourceColumn,
    );
  }
  /** A synchronous, null-propagating scalar transformation. */
  apply<R>(fn: (value: T) => R): Expr<R> {
    return combine([this], (x) => fn(x as T));
  }
  zip<R>(other: unknown, fn: (a: T, b: unknown) => R): Expr<R> {
    return combine([this, literal(other)], (a, b) => fn(a as T, b));
  }
  map<R, Skip extends boolean = true>(
    fn: (value: UdfInput<T, Skip>, signal?: AbortSignal) => MaybePromise<R>,
    options: UdfOptions<Skip> = {},
  ): Expr<R> {
    return new Expr<R>(
      options.name ?? this.name,
      this.refs,
      this.scope,
      async (b) => {
        const values = await b.eval(this);
        return concurrent(
          values,
          options.concurrency ?? b.ctx.concurrency,
          b.ctx.signal,
          async (value, i) => {
            if (value == null && options.skipNulls !== false) {
              return null;
            }
            try {
              const input = (value ?? null) as UdfInput<T, Skip>;
              return (await fn(input, b.ctx.signal)) ?? null;
            } catch (error) {
              b.ctx.signal?.throwIfAborted();
              if (options.onError === "null") {
                return null;
              }
              throw new Error(
                `${options.name ?? this.name} at batch row ${i}: ${error instanceof Error ? error.message : String(error)}`,
                { cause: error },
              );
            }
          },
        );
      },
    );
  }
  mapBatches<R, Skip extends boolean = true>(
    fn: (
      values: UdfInput<T, Skip>[],
      signal?: AbortSignal,
    ) => MaybePromise<readonly R[]>,
    options: BatchOptions<Skip> = {},
  ): Expr<R> {
    if (this.scope === "aggregate") {
      throw new Error("Batch functions expect row input");
    }
    return new Expr<R>(
      options.name ?? this.name,
      this.refs,
      this.scope === "window" ? "window" : "row",
      async (b) => {
        const input = await b.vector(this),
          output = Array<unknown>(input.length).fill(null);
        const indices = input.flatMap((v, i) =>
          v == null && options.skipNulls !== false ? [] : [i],
        );
        const size = integer(
          options.batchSize ?? b.ctx.batchSize,
          "batchSize",
          1,
        );
        const starts = Array.from(
          { length: Math.ceil(indices.length / size) },
          (_, i) => i * size,
        );
        await concurrent(
          starts,
          options.concurrency ?? 1,
          b.ctx.signal,
          async (start) => {
            const group = indices.slice(start, start + size);
            let result: readonly R[];
            try {
              result = await fn(
                group.map((i) => (input[i] ?? null) as UdfInput<T, Skip>),
                b.ctx.signal,
              );
            } catch (error) {
              b.ctx.signal?.throwIfAborted();
              if (options.onError === "null") {
                return;
              }
              throw error;
            }
            if (result?.length !== group.length) {
              throw new Error(
                `Batch function returned ${result?.length} values for ${group.length} inputs`,
              );
            }
            group.forEach((idx, i) => {
              output[idx] = result[i] ?? null;
            });
          },
        );
        return output;
      },
    );
  }
  add(x: unknown) {
    return this.zip(x, (a, b) => arithmetic(a, b, "+"));
  }
  sub(x: unknown) {
    return this.zip(x, (a, b) => arithmetic(a, b, "-"));
  }
  mul(x: unknown) {
    return this.zip(x, (a, b) => arithmetic(a, b, "*"));
  }
  div(x: unknown) {
    return this.zip(x, (a, b) => arithmetic(a, b, "/"));
  }
  mod(x: unknown) {
    return this.zip(x, (a, b) => arithmetic(a, b, "%"));
  }
  pow(x: unknown) {
    return this.zip(x, (a, b) => arithmetic(a, b, "**"));
  }
  tryDivide(x: unknown) {
    return this.zip(x, (a, b) =>
      b === 0 || b === 0n ? null : arithmetic(a, b, "/"),
    );
  }
  abs() {
    return this.apply((x) => Math.abs(numberValue(x)));
  }
  sqrt() {
    return this.apply((x) => Math.sqrt(numberValue(x)));
  }
  floor() {
    return this.apply((x) => Math.floor(numberValue(x)));
  }
  ceil() {
    return this.apply((x) => Math.ceil(numberValue(x)));
  }
  round(places = 0) {
    if (!Number.isInteger(places) || Math.abs(places) > 308) {
      throw new RangeError(
        "Expected integral decimal places between -308 and 308",
      );
    }
    const scale = 10 ** places;
    return this.apply((x) => {
      const value = numberValue(x);
      const scaled = Math.abs(value) * scale;
      if (!Number.isFinite(scaled)) {
        return value;
      }
      const rounded = (Math.sign(value) * Math.round(scaled)) / scale;
      return rounded === 0 ? 0 : rounded;
    });
  }
  log(base = Math.E) {
    return this.apply((x) => Math.log(numberValue(x)) / Math.log(base));
  }
  exp() {
    return this.apply((x) => Math.exp(numberValue(x)));
  }
  clip(low: number, high: number) {
    if (low > high) {
      throw new RangeError("Invalid bounds");
    }
    return this.apply((x) => Math.max(low, Math.min(high, numberValue(x))));
  }
  eq(x: unknown) {
    return this.zip(x, equal);
  }
  eqNullSafe(x: unknown) {
    return combine([this, literal(x)], equal, false);
  }
  ne(x: unknown) {
    return this.zip(x, (a, b) => !equal(a, b));
  }
  lt(x: unknown) {
    return this.zip(x, (a, b) => compare(a, b) < 0);
  }
  lte(x: unknown) {
    return this.zip(x, (a, b) => compare(a, b) <= 0);
  }
  gt(x: unknown) {
    return this.zip(x, (a, b) => compare(a, b) > 0);
  }
  gte(x: unknown) {
    return this.zip(x, (a, b) => compare(a, b) >= 0);
  }
  between(low: unknown, high: unknown) {
    return this.gte(low).and(this.lte(high));
  }
  isIn(values: readonly unknown[]) {
    const keys = new Set(values.map(key));
    if (!keys.size) {
      return lit(false);
    }
    const missing = keys.has("null") ? null : false;
    return this.apply((x) => (keys.has(key(x)) ? true : missing));
  }
  and(x: unknown) {
    return logical(this, literal(x), false);
  }
  or(x: unknown) {
    return logical(this, literal(x), true);
  }
  not() {
    return this.apply((x) => !bool(x));
  }
  isNull() {
    return combine([this], (x) => x == null, false);
  }
  notNull() {
    return combine([this], (x) => x != null, false);
  }
  isNaN() {
    return this.apply(Number.isNaN);
  }
  fillNull(x: unknown) {
    return coalesce(this, x);
  }
  fillNaN(x: unknown) {
    return fallback([this, literal(x)], Number.isNaN);
  }
  ifElse(yes: unknown, no: unknown) {
    return conditional(this, yes, no);
  }
  cast(type: CastType) {
    return this.apply((x) => castValue(x, type));
  }
  tryCast(type: CastType) {
    return this.apply((x) => {
      try {
        return castValue(x, type);
      } catch {
        return null;
      }
    });
  }
  get(k: string | number, fallback: unknown = null) {
    return this.apply((x) => {
      if (typeof k === "number") {
        return listValue(x).at(k) ?? fallback;
      }
      return Object.hasOwn(x as object, k) ? (x as Row)[k] : fallback;
    });
  }
  aggregate<R>(fn: (values: (T | null)[]) => MaybePromise<R>): Expr<R> {
    if (this.scope === "aggregate" || this.scope === "window") {
      throw new Error("Nested aggregate or window function");
    }
    return new Expr<R>(this.name, this.refs, "aggregate", async (b) => [
      (await fn((await b.vector(this)).slice() as (T | null)[])) ?? null,
    ]);
  }
  reduce(op: Reduction, ddof = 1) {
    return reduction({ input: this, op, ddof });
  }
  count() {
    return this.reduce("count") as Expr<number>;
  }
  countDistinct() {
    return this.reduce("countDistinct");
  }
  sum() {
    return this.reduce("sum");
  }
  product() {
    return this.reduce("product");
  }
  mean() {
    return this.reduce("mean");
  }
  avg() {
    return this.mean();
  }
  min() {
    return this.reduce("min");
  }
  max() {
    return this.reduce("max");
  }
  median() {
    return this.reduce("median");
  }
  percentile(fraction: number) {
    return reduction({
      input: this,
      op: "median",
      ddof: 1,
      fraction: fraction ?? NaN,
    }) as Expr<number | null>;
  }
  stddev(ddof = 1) {
    return this.reduce("stddev", ddof);
  }
  variance(ddof = 1) {
    return this.reduce("var", ddof);
  }
  listAgg() {
    return this.reduce("list") as Expr<T[]>;
  }
  setAgg() {
    return this.reduce("set");
  }
  first() {
    return this.reduce("first");
  }
  last() {
    return this.reduce("last");
  }
  anyValue() {
    return this.reduce("anyValue");
  }
  over(spec: WindowSpec = {}): Expr<T> {
    return over(this, spec);
  }
  lag(offset = 1, defaultValue: unknown = null) {
    return lag(this, offset, defaultValue);
  }
  lead(offset = 1, defaultValue: unknown = null) {
    return lead(this, offset, defaultValue);
  }
  get str() {
    return strMethods(this);
  }
  get list() {
    return listMethods(this);
  }
  get dt() {
    return dtMethods(this);
  }
  get image() {
    return mediaNamespaces(this).image;
  }
  get audio() {
    return mediaNamespaces(this).audio;
  }
  get video() {
    return mediaNamespaces(this).video;
  }
  get url() {
    return mediaNamespaces(this).url;
  }
  get file() {
    return mediaNamespaces(this).file;
  }
  get document() {
    return mediaNamespaces(this).document;
  }
  get embedding() {
    return mediaNamespaces(this).embedding;
  }
  get tensor() {
    return mediaNamespaces(this).tensor;
  }
}

export function col<T = unknown>(name: string): Expr<T> {
  if (!name) {
    throw new Error("Expected a column name");
  }
  return new Expr<T>(
    name,
    [name],
    "row",
    (b) => b.column(name),
    undefined,
    name,
  );
}
export function lit<T>(value: T): Expr<T> {
  return new Expr<T>("literal", [], "literal", () => [value ?? null]);
}
export function countRows() {
  return lit(1).reduce("countAll").alias("count") as Expr<number>;
}
export { udf, batchUdf } from "./expressions/udf.js";
