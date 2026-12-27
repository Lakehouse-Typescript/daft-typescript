import { bool, compare, key, numberValue } from "./core.js";
export type Reduction =
  | "count"
  | "countAll"
  | "countDistinct"
  | "sum"
  | "product"
  | "min"
  | "max"
  | "mean"
  | "median"
  | "stddev"
  | "var"
  | "list"
  | "set"
  | "first"
  | "last"
  | "anyValue"
  | "boolAnd"
  | "boolOr";

/** Scalar statistics keep constant state. Collection reducers retain only their payload. */
export class Accumulator {
  private rows = 0;
  private valid = 0;
  private value: unknown = null;
  private mean = 0;
  private m2 = 0;
  private list?: unknown[];
  private distinct?: Map<string, unknown>;
  constructor(
    readonly op: Reduction,
    readonly ddof = 1,
  ) {
    if (op === "list" || op === "median") this.list = [];
    if (op === "set" || op === "countDistinct") this.distinct = new Map();
  }
  add(x: unknown) {
    this.rows++;
    if (this.op === "list") {
      this.list!.push(x);
      return;
    }
    if (this.op === "first") {
      if (this.rows === 1) this.value = x;
      return;
    }
    if (this.op === "last") {
      this.value = x;
      return;
    }
    if (x == null) return;
    this.valid++;
    switch (this.op) {
      case "count":
      case "countAll":
        return;
      case "set":
      case "countDistinct":
        this.distinct!.set(key(x), x);
        return;
      case "median":
        this.list!.push(numberValue(x));
        return;
      case "min":
      case "max":
        if (
          this.valid === 1 ||
          compare(x, this.value) * (this.op === "max" ? 1 : -1) > 0
        )
          this.value = x;
        return;
      case "anyValue":
        if (this.valid === 1) this.value = x;
        return;
      case "boolAnd":
      case "boolOr": {
        const v = bool(x);
        this.value =
          this.valid === 1
            ? v
            : this.op === "boolAnd"
              ? this.value && v
              : this.value || v;
        return;
      }
      case "sum":
      case "product": {
        if (this.valid === 1) {
          this.value = typeof x === "bigint" ? x : numberValue(x);
          return;
        }
        if (typeof this.value === "bigint" && typeof x === "bigint") {
          this.value = this.op === "sum" ? this.value + x : this.value * x;
        } else {
          const a = numberValue(this.value),
            b = numberValue(x);
          this.value = this.op === "sum" ? a + b : a * b;
        }
        return;
      }
      case "var":
      case "mean":
      case "stddev": {
        // Welford's recurrence avoids subtracting two large sums of squares.
        const v = numberValue(x),
          delta = v - this.mean;
        this.mean += delta / this.valid;
        this.m2 += delta * (v - this.mean);
        return;
      }
      default:
        throw new TypeError(`Unknown reduction: ${this.op}`);
    }
  }
  finish(): unknown {
    switch (this.op) {
      case "countAll":
        return this.rows;
      case "count":
        return this.valid;
      case "countDistinct":
        return this.distinct!.size;
      case "set":
        return [...this.distinct!.values()];
      case "list":
        return this.list;
      case "median":
        return percentile(this.list!, 0.5);
      case "mean":
        return this.valid ? this.mean : null;
      case "var":
      case "stddev": {
        if (this.valid <= this.ddof) return null;
        const variance = this.m2 / (this.valid - this.ddof);
        return this.op === "stddev" ? Math.sqrt(variance) : variance;
      }
      default:
        return this.value ?? null;
    }
  }
}
export function reduce(values: readonly unknown[], op: Reduction, ddof = 1) {
  const state = new Accumulator(op, ddof);
  for (const x of values) state.add(x);
  return state.finish();
}
export function percentile(values: readonly unknown[], fraction: number) {
  if (!(fraction >= 0 && fraction <= 1))
    throw new RangeError("Percentile must be in [0, 1]");
  const sorted = values
    .filter((x) => x != null)
    .map(numberValue)
    .sort(compare);
  if (!sorted.length) return null;
  const pos = fraction * (sorted.length - 1),
    low = Math.floor(pos);
  return sorted[low] + (sorted[Math.ceil(pos)] - sorted[low]) * (pos - low);
}
