import {
  bool,
  compare,
  concurrent,
  equal,
  integer,
  key,
  listValue,
  numberValue,
  ordering,
  requireColumns,
  stringValue,
  valueAt,
  type Context,
  type MaybePromise,
  type Row,
  type SortOptions,
  type OnError,
} from "./core.js";
import {
  Accumulator,
  percentile,
  reduce,
  type Reduction,
} from "./aggregate.js";
import { mediaNamespaces } from "./modalities.js";
import { jsonParser, type JsonNumberOptions } from "./json.js";

export type Column = string | Expr;
export type Selection = Column | readonly Column[];
export type Scope = "literal" | "row" | "aggregate" | "window";
type Evaluator = (batch: Batch) => MaybePromise<unknown[]>;
export type CastType =
  | "int"
  | "int32"
  | "int64"
  | "float"
  | "float32"
  | "float64"
  | "string"
  | "utf8"
  | "bool"
  | "boolean"
  | "binary"
  | "timestamp"
  | "date"
  | "bigint";
export interface UdfOptions {
  onError?: OnError;
  concurrency?: number;
  skipNulls?: boolean;
  name?: string;
}
export interface BatchOptions extends UdfOptions {
  batchSize?: number;
}
export interface WindowSpec extends SortOptions {
  partitionBy?: Selection;
  orderBy?: Selection;
  /** Inclusive relative row bounds. null means an unbounded end. */
  rows?: readonly [number | null, number | null];
}

export class Batch {
  private readonly cache = new Map<Expr, Promise<unknown[]>>();
  constructor(
    readonly names: string[],
    readonly rows: Row[],
    readonly ctx: Context,
  ) {}
  private cached(expr: Expr): Promise<unknown[]> | undefined {
    const own = this.cache.get(expr);
    if (own || !(this instanceof SelectedBatch)) return own;
    // Reuse values already requested by a predicate or a sibling projection.
    const parent = this.source.cached(expr);
    if (!parent || expr.scope === "literal") return parent;
    const selected = parent.then((values) =>
      this.indices.map((i) => values[i]),
    );
    this.cache.set(expr, selected);
    return selected;
  }
  eval(expr: Expr): Promise<unknown[]> {
    const cached = this.cached(expr);
    if (cached) return cached;
    this.ctx.signal?.throwIfAborted();
    requireColumns(this.names, expr.refs);
    const promise = Promise.resolve(expr.evaluate(this));
    this.cache.set(expr, promise);
    return promise;
  }
  async vector(expr: Expr): Promise<unknown[]> {
    const values = await this.eval(expr);
    return expr.scope === "literal" || expr.scope === "aggregate"
      ? Array(this.rows.length).fill(values[0])
      : values;
  }
  async vectors(exprs: Expr[]): Promise<unknown[][]> {
    return Promise.all(exprs.map((e) => this.vector(e)));
  }
  subset(indices: number[]) {
    return new Batch(
      this.names,
      indices.map((i) => this.rows[i]),
      this.ctx,
    );
  }
}

// A window reorders and slices rows. Evaluate row inputs in the original
// batch so overlapping frames and separate windows share the same values.
class WindowBatch extends Batch {
  constructor(
    private readonly source: Batch,
    private readonly indices: number[],
  ) {
    super(
      source.names,
      indices.map((i) => source.rows[i]),
      source.ctx,
    );
  }

  override async eval(expr: Expr): Promise<unknown[]> {
    if (expr.scope === "literal") return this.source.eval(expr);
    if (expr.scope !== "row") return super.eval(expr);
    const values = await this.source.eval(expr);
    return this.indices.map((i) => values[i]);
  }

  frame(start: number, end: number) {
    return new WindowBatch(this.source, this.indices.slice(start, end));
  }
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
export function scopeOf(inputs: Expr[]): Scope {
  const scopes = new Set(inputs.map((e) => e.scope));
  if (scopes.has("aggregate") && (scopes.has("row") || scopes.has("window")))
    throw new Error("Use over() to mix aggregates and rows");
  return scopes.has("aggregate")
    ? "aggregate"
    : scopes.has("window")
      ? "window"
      : scopes.has("row")
        ? "row"
        : "literal";
}
function valueAtIndex(values: unknown[], i: number) {
  return values.length === 1 ? values[0] : values[i];
}
function combine<T>(
  inputs: Expr[],
  fn: (...values: unknown[]) => T,
  skipNulls = true,
  name = inputs[0]?.name ?? "literal",
) {
  const scope = scopeOf(inputs);
  return new Expr<T>(name, refs(inputs), scope, async (batch) => {
    const columns = await Promise.all(inputs.map((e) => batch.eval(e)));
    const n =
      scope === "literal" || scope === "aggregate" ? 1 : batch.rows.length;
    return Array.from({ length: n }, (_, i) => {
      const args = columns.map((v) => valueAtIndex(v, i));
      return skipNulls && args.some((x) => x == null)
        ? null
        : (fn(...args) ?? null);
    });
  });
}

function castValue(x: unknown, type: CastType): unknown {
  switch (type) {
    case "string":
    case "utf8":
      return x instanceof Uint8Array
        ? new TextDecoder("utf8", { fatal: true, ignoreBOM: true }).decode(x)
        : String(x);
    case "binary":
      return x instanceof Uint8Array
        ? x
        : new TextEncoder().encode(stringValue(x));
    case "bool":
    case "boolean":
      if (x === true || x === "true" || x === 1) return true;
      if (x === false || x === "false" || x === 0) return false;
      break;
    case "bigint":
      return BigInt(x as string | number | bigint);
    case "date":
    case "timestamp": {
      const d = new Date(x as string | number);
      if (Number.isNaN(d.getTime())) break;
      if (type === "date") d.setUTCHours(0, 0, 0, 0);
      return d;
    }
    case "int":
    case "int32":
    case "int64":
    case "float":
    case "float32":
    case "float64": {
      if (typeof x === "string" && !x.trim()) break;
      const n = Number(x);
      if (!Number.isFinite(n)) break;
      if (type.startsWith("float"))
        return type === "float32" ? Math.fround(n) : n;
      if (
        !Number.isSafeInteger(Math.trunc(n)) ||
        (type === "int32" && (n < -(2 ** 31) || n >= 2 ** 31))
      )
        break;
      return Math.trunc(n);
    }
  }
  throw new TypeError(`Cannot cast ${String(x)} to ${type}`);
}
export function arithmetic(
  a: unknown,
  b: unknown,
  op: "+" | "-" | "*" | "/" | "%" | "**",
) {
  if (op === "+" && typeof a === "string" && typeof b === "string")
    return a + b;
  if (typeof a === "bigint" && typeof b === "bigint") {
    switch (op) {
      case "+":
        return a + b;
      case "-":
        return a - b;
      case "*":
        return a * b;
      case "/":
        return a / b;
      case "%":
        return a % b;
      case "**":
        return a ** b;
    }
  }
  const x = numberValue(a),
    y = numberValue(b);
  switch (op) {
    case "+":
      return x + y;
    case "-":
      return x - y;
    case "*":
      return x * y;
    case "/":
      return x / y;
    case "%":
      return x % y;
    case "**":
      return x ** y;
  }
}

export interface Reducer {
  input: Expr;
  op: Reduction;
  ddof: number;
  create?: () => Pick<Accumulator, "add" | "finish">;
}

export function createAccumulator(reducer: Reducer) {
  return reducer.create?.() ?? new Accumulator(reducer.op, reducer.ddof);
}

export function reduction(reducer: Reducer) {
  const { input, ddof } = reducer;
  integer(ddof, "ddof");
  if (input.scope === "aggregate" || input.scope === "window")
    throw new Error("Nested aggregate or window function");
  return new Expr(
    input.name,
    input.refs,
    "aggregate",
    async (b) => {
      const state = createAccumulator(reducer);
      for (const value of await b.vector(input)) state.add(value);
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
  ) {}
  alias(name: string): Expr<T> {
    return new Expr<T>(
      name,
      this.refs,
      this.scope,
      (b) => b.eval(this),
      this.reducer,
    );
  }
  /** A synchronous, null-propagating scalar transformation. */
  apply<R>(fn: (value: T) => R): Expr<R> {
    return combine([this], (x) => fn(x as T));
  }
  zip<R>(other: unknown, fn: (a: T, b: unknown) => R): Expr<R> {
    return combine([this, literal(other)], (a, b) => fn(a as T, b));
  }
  map<R>(
    fn: (value: T, signal?: AbortSignal) => MaybePromise<R>,
    options: UdfOptions = {},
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
            if (value == null && options.skipNulls !== false) return null;
            try {
              return (await fn(value as T, b.ctx.signal)) ?? null;
            } catch (error) {
              b.ctx.signal?.throwIfAborted();
              if (options.onError === "null") return null;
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
  mapBatches<R>(
    fn: (values: T[], signal?: AbortSignal) => MaybePromise<readonly R[]>,
    options: BatchOptions = {},
  ): Expr<R> {
    if (this.scope === "aggregate")
      throw new Error("Batch functions expect row input");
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
                group.map((i) => input[i] as T),
                b.ctx.signal,
              );
            } catch (error) {
              b.ctx.signal?.throwIfAborted();
              if (options.onError === "null") return;
              throw error;
            }
            if (result?.length !== group.length)
              throw new Error(
                `Batch function returned ${result?.length} values for ${group.length} inputs`,
              );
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
    if (!Number.isInteger(places) || Math.abs(places) > 308)
      throw new RangeError(
        "Expected integral decimal places between -308 and 308",
      );
    const scale = 10 ** places;
    return this.apply((x) => {
      const value = numberValue(x);
      const scaled = Math.abs(value) * scale;
      if (!Number.isFinite(scaled)) return value;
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
    if (low > high) throw new RangeError("Invalid bounds");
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
    if (!keys.size) return lit(false);
    return this.apply((x) =>
      keys.has(key(x)) ? true : keys.has("null") ? null : false,
    );
  }
  and(x: unknown): Expr<boolean | null> {
    return combine(
      [this, literal(x)],
      (a, b) =>
        bool(a) === false || bool(b) === false
          ? false
          : a == null || b == null
            ? null
            : true,
      false,
    );
  }
  or(x: unknown): Expr<boolean | null> {
    return combine(
      [this, literal(x)],
      (a, b) =>
        bool(a) === true || bool(b) === true
          ? true
          : a == null || b == null
            ? null
            : false,
      false,
    );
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
      if (typeof k === "number") return listValue(x).at(k) ?? fallback;
      return Object.hasOwn(x as object, k) ? (x as Row)[k] : fallback;
    });
  }
  aggregate<R>(fn: (values: T[]) => MaybePromise<R>): Expr<R> {
    if (this.scope === "aggregate" || this.scope === "window")
      throw new Error("Nested aggregate or window function");
    return new Expr<R>(this.name, this.refs, "aggregate", async (b) => [
      (await fn((await b.vector(this)) as T[])) ?? null,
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
    return this.aggregate((v) => percentile(v, fraction));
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
    if (this.scope !== "aggregate")
      throw new Error("over() requires an aggregate");
    const bounds = spec.rows;
    if (
      bounds !== undefined &&
      (!Array.isArray(bounds) ||
        bounds.length !== 2 ||
        ![bounds[0], bounds[1]].every(
          (x) => x === null || Number.isSafeInteger(x),
        ) ||
        (bounds[0] ?? -Infinity) > (bounds[1] ?? Infinity))
    )
      throw new RangeError("Invalid window bounds");
    return windowExpr(this.name, this.refs, spec, async (b) => {
      if (!bounds || (bounds[0] === null && bounds[1] === null))
        return b.vector(this);
      const [lower, upper] = bounds;
      const n = b.rows.length;
      const reducer = this.reducer;
      const values = reducer && (await b.vector(reducer.input));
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
        const end =
          upper === null ? n : Math.min(n, Math.max(0, i + upper + 1));
        if (reducer && values) {
          const state = running ?? createAccumulator(reducer);
          if (!running) cursor = start;
          while (cursor < end) state.add(values[cursor++]);
          result.push(state.finish());
        } else {
          result.push((await b.frame(start, end).eval(this))[0]);
        }
      }
      return result;
    });
  }
  lag(offset = 1, defaultValue: unknown = null) {
    return lag(this, offset, defaultValue);
  }
  lead(offset = 1, defaultValue: unknown = null) {
    return lead(this, offset, defaultValue);
  }
  get str() {
    const map = <R>(fn: (s: string) => R) =>
      this.apply((x) => fn(stringValue(x)));
    return {
      lower: () => map((x) => x.toLowerCase()),
      upper: () => map((x) => x.toUpperCase()),
      strip: () => map((x) => x.trim()),
      length: () => map((x) => [...x].length),
      lengthBytes: () => map((x) => Buffer.byteLength(x)),
      startsWith: (s: string) => map((x) => x.startsWith(s)),
      endsWith: (s: string) => map((x) => x.endsWith(s)),
      contains: (s: string) => map((x) => x.includes(s)),
      split: (by: string | RegExp) => map((x) => x.split(by)),
      replace: (pattern: string | RegExp, replacement: string) =>
        map((x) =>
          typeof pattern === "string"
            ? x.replaceAll(pattern, replacement)
            : x.replace(pattern, replacement),
        ),
      match: (pattern: string | RegExp) =>
        map((x) => new RegExp(pattern).test(x)),
      extract: (pattern: string | RegExp, group = 0) =>
        map((x) => new RegExp(pattern).exec(x)?.[group] ?? null),
      slice: (start: number, end?: number) =>
        map((x) => [...x].slice(start, end).join("")),
      normalize: (form: "NFC" | "NFD" | "NFKC" | "NFKD" = "NFC") =>
        map((x) => x.normalize(form)),
      json: (options: JsonNumberOptions = {}) => map(jsonParser(options)),
    };
  }
  get list() {
    const map = <R>(fn: (v: readonly unknown[]) => R) =>
      this.apply((x) => fn(listValue(x)));
    return {
      length: () => map((v) => v.length),
      count: () => map((v) => reduce(v, "count")),
      get: (i: number, fallback?: unknown) => this.get(i, fallback),
      contains: (x: unknown) => map((v) => v.some((y) => equal(x, y))),
      join: (sep: string) => map((v) => v.join(sep)),
      distinct: () => map((v) => reduce(v, "set")),
      sum: () => map((v) => reduce(v, "sum")),
      mean: () => map((v) => reduce(v, "mean")),
      min: () => map((v) => reduce(v, "min")),
      max: () => map((v) => reduce(v, "max")),
      sort: (desc = false) =>
        map((v) => [...v].sort((a, b) => compare(a, b) * (desc ? -1 : 1))),
      slice: (start: number, end?: number) => map((v) => v.slice(start, end)),
      flatten: () => map((v) => v.flat()),
      map: <R>(fn: (x: unknown, i: number) => R) => map((v) => v.map(fn)),
      filter: (fn: (x: unknown, i: number) => boolean) =>
        map((v) => v.filter(fn)),
    };
  }
  get dt() {
    const part = (fn: (date: Date) => number) =>
      this.apply((x) => fn(castValue(x, "timestamp") as Date));
    return {
      year: () => part((d) => d.getUTCFullYear()),
      month: () => part((d) => d.getUTCMonth() + 1),
      day: () => part((d) => d.getUTCDate()),
      hour: () => part((d) => d.getUTCHours()),
      minute: () => part((d) => d.getUTCMinutes()),
      second: () => part((d) => d.getUTCSeconds()),
      dayOfWeek: () => part((d) => (d.getUTCDay() + 6) % 7),
      date: () => this.cast("date"),
      epochMs: () => part((d) => d.getTime()),
    };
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
  if (!name) throw new Error("Expected a column name");
  return new Expr<T>(name, [name], "row", (b) =>
    b.rows.map((r) => valueAt(r, name)),
  );
}
export function lit<T>(value: T): Expr<T> {
  return new Expr<T>("literal", [], "literal", () => [value ?? null]);
}
export function countRows() {
  return lit(1).reduce("countAll").alias("count") as Expr<number>;
}
export function coalesce(...args: unknown[]) {
  return args.length
    ? fallback(args.map(literal), (v) => v == null)
    : lit(null);
}

// Branches select rows before evaluating fallible casts and callbacks.
// Only the window itself needs the complete input to resolve positions.
class SelectedBatch extends Batch {
  constructor(
    readonly source: Batch,
    readonly indices: number[],
  ) {
    super(
      source.names,
      indices.map((i) => source.rows[i]),
      source.ctx,
    );
  }
}

function selectedValues(batch: Batch, expr: Expr, indices: number[]) {
  const selected =
    indices.length === batch.rows.length
      ? batch
      : new SelectedBatch(batch, indices);
  return selected.vector(expr);
}

function fallback(args: Expr[], missing: (value: unknown) => boolean): Expr {
  const scope = scopeOf(args);
  return new Expr(args[0].name, refs(args), scope, async (batch) => {
    if (scope === "literal" || scope === "aggregate") {
      let values = await batch.eval(args[0]);
      for (let i = 1; i < args.length && missing(values[0]); i++)
        values = await batch.eval(args[i]);
      return values;
    }
    const output = (await batch.vector(args[0])).slice();
    let pending = output.flatMap((value, i) => (missing(value) ? [i] : []));
    for (let i = 1; i < args.length && pending.length; i++) {
      const values = await selectedValues(batch, args[i], pending);
      pending = pending.filter((index, j) => {
        output[index] = values[j];
        return missing(values[j]);
      });
    }
    return output;
  });
}
export function struct(fields: Record<string, unknown>) {
  const names = Object.keys(fields);
  return combine(
    Object.values(fields).map(literal),
    (...v) => Object.fromEntries(names.map((n, i) => [n, v[i]])),
    false,
    "struct",
  );
}
export function makeList(...args: unknown[]) {
  return combine(args.map(literal), (...v) => v, false, "list");
}
export function concatStr(...args: unknown[]) {
  return combine(args.map(literal), (...v) => v.join(""));
}
export function when(condition: Expr, then: unknown) {
  return { otherwise: (other: unknown) => conditional(condition, then, other) };
}
function conditional(condition: Expr, then: unknown, otherwise: unknown): Expr {
  const yes = literal(then),
    no = literal(otherwise);
  const inputs = [condition, yes, no],
    scope = scopeOf(inputs);
  if (scope === "literal" || scope === "aggregate")
    return new Expr(yes.name, refs(inputs), scope, async (batch) => {
      const [test] = await batch.eval(condition);
      return test == null ? [null] : batch.eval(bool(test) ? yes : no);
    });
  // Evaluate branches only for the rows that selected them, including fallible UDFs.
  return new Expr(yes.name, refs(inputs), scope, async (b) => {
    const mask = await b.vector(condition),
      out = Array<unknown>(b.rows.length).fill(null);
    for (const [match, expr] of [
      [true, yes],
      [false, no],
    ] as const) {
      const indices = mask.flatMap((v, i) => (bool(v) === match ? [i] : []));
      if (!indices.length) continue;
      const values = await selectedValues(b, expr, indices);
      indices.forEach((idx, i) => {
        out[idx] = values[i];
      });
    }
    return out;
  });
}
export function udf<A extends unknown[], R>(
  fn: (...args: A) => MaybePromise<R>,
  options: UdfOptions = {},
) {
  return (...args: { [I in keyof A]: Expr<A[I]> | A[I] }) =>
    makeList(...args)
      .map((values) => {
        if (options.skipNulls !== false && values.some((v) => v == null))
          return null;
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
  )
    throw new Error("Window keys require row expressions");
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
        if (!partitions.has(k)) partitions.set(k, []);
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
          if (i && cmp(i - 1, i)) n = kind === "dense_rank" ? n + 1 : i + 1;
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
