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

// Separating whole units of 2^1023 leaves room to add two finite terms
// while retaining subnormal addends at their original precision.
const UNIT = 2 ** 1023;

// Recover the remainder of high / count. Splitting the quotient gives two
// products that fit in 53 bits for a count of at most 26 bits.
function divisionRemainder(high: number, quotient: number, count: number) {
  const split = (2 ** 27 + 1) * quotient;
  const upper = split - (split - quotient);
  const lower = quotient - upper;
  return high - upper * count - lower * count;
}

// Combine a multi-part result in units of the smallest subnormal (2^-1074).
// Round once, after division, so a low bit can still decide a halfway case.
function roundedTotal(units: number, parts: number[], divisor: number) {
  const view = new DataView(new ArrayBuffer(8));
  const hidden = 1n << 52n;
  let integer = BigInt(units) << 2097n; // 1023 + 1074
  for (const part of parts) {
    view.setFloat64(0, Math.abs(part));
    const bits = view.getBigUint64(0);
    const exponent = bits >> 52n;
    let magnitude = bits & (hidden - 1n);
    if (exponent) {
      magnitude = (magnitude + hidden) << (exponent - 1n);
    }
    integer += part < 0 ? -magnitude : magnitude;
  }
  const negative = integer < 0;
  if (negative) {
    integer = -integer;
  }
  const count = BigInt(divisor);
  const shift = Math.max(0, (integer / count).toString(2).length - 53);
  const step = count << BigInt(shift);
  let significant = integer / step;
  const twiceRemainder = (integer % step) * 2n;
  if (twiceRemainder > step || (twiceRemainder === step && significant % 2n)) {
    significant++;
  }
  const result = Number(significant) * 2 ** (shift - 1074);
  return negative ? -result : result;
}

class RunningSum {
  private units = 0;
  private parts: number[] = [];
  private special = 0;

  add(value: number) {
    if (this.parts.length === 1 && Number.isSafeInteger(value)) {
      const previous = this.parts[0];
      if (
        Number.isSafeInteger(previous) &&
        Number.isSafeInteger(previous + value)
      ) {
        this.parts[0] = previous + value;
        return;
      }
    }
    if (!Number.isFinite(value)) {
      this.special += value;
      return;
    }
    if (Math.abs(value) >= UNIT) {
      const sign = Math.sign(value);
      this.units += sign;
      value -= sign * UNIT;
    }
    // FastTwoSum leaves the exact rounding error in the smaller component.
    // The non-overlapping parts occupy distinct bits of the binary64 range,
    // so precision bounds the amount of state per group.
    let kept = 0;
    for (let i = 0; i < this.parts.length; i++) {
      let small = this.parts[i];
      if (Math.abs(small) > Math.abs(value)) {
        const swap = value;
        value = small;
        small = swap;
      }
      const sum = value + small;
      const error = small - (sum - value);
      if (error !== 0) {
        this.parts[kept++] = error;
      }
      value = sum;
    }
    if (Math.abs(value) >= UNIT) {
      const sign = Math.sign(value);
      this.units += sign;
      value -= sign * UNIT;
    }
    if (value !== 0) {
      this.parts[kept++] = value;
    }
    if (kept < this.parts.length) {
      this.parts.length = kept;
    }
  }

  // For integer inputs every retained rounding error is itself an integer.
  // Recover those bits before converting a wide result to a single double.
  integerResult() {
    if (this.units === 0 && this.parts.length <= 1) {
      const n = this.parts[0] ?? 0;
      if (Number.isSafeInteger(n)) {
        return n;
      }
    }
    let total = BigInt(this.units) << 1023n;
    for (const part of this.parts) {
      total += BigInt(part);
    }
    const n = Number(total);
    return Number.isSafeInteger(n) ? n : total;
  }

  result(divisor = 1) {
    if (this.special !== 0) {
      return this.special;
    }
    if (this.units === 0) {
      if (this.parts.length <= 1) {
        return (this.parts[0] ?? 0) / divisor;
      }
      if (divisor === 1 && this.parts.length === 2) {
        return this.parts[0] + this.parts[1];
      }
      // Running windows finish every row. For ordinary magnitudes, bracket
      // the correction with a generous allowance for its own rounding error.
      // A boundary inside the interval needs the exact integer calculation.
      const last = this.parts.length - 1;
      const high = this.parts[last];
      const q = high / divisor;
      const magnitude = Math.abs(q);
      if (
        divisor < 2 ** 26 &&
        magnitude >= 2 ** -900 &&
        magnitude <= 2 ** 900
      ) {
        let low = 0;
        for (let i = 0; i < last; i++) {
          low += this.parts[i];
        }
        const residual =
          divisor === 1 ? 0 : divisionRemainder(high, q, divisor);
        const correction = (residual + low) / divisor;
        const margin = magnitude * 2 ** -90;
        const lower = q + (correction - margin);
        if (lower === q + (correction + margin)) {
          return lower;
        }
      }
    }
    return roundedTotal(this.units, this.parts, divisor);
  }
}

// SQL arithmetic may promote only some rows to bigint. Keep the floating
// expansion intact in case a later row introduces a fractional value.
export class SqlSum {
  private numbers?: RunningSum;
  private integers = true;
  private wide?: bigint;

  add(x: unknown) {
    if (x == null) {
      return;
    }
    if (typeof x === "bigint") {
      this.wide = (this.wide ?? 0n) + x;
    } else {
      const n = numberValue(x);
      this.integers &&= Number.isSafeInteger(n);
      (this.numbers ??= new RunningSum()).add(n);
    }
    if (!this.integers && this.wide !== undefined) {
      throw new TypeError(
        "SQL SUM accepts only safe integer numbers alongside bigint values",
      );
    }
  }

  finish() {
    if (!this.numbers) {
      return this.wide ?? null;
    }
    if (!this.integers) {
      return this.numbers.result();
    }
    const n = this.numbers.integerResult();
    return this.wide === undefined ? n : this.wide + BigInt(n);
  }
}

// Center Welford's recurrence on the first sample. Power-of-two units keep
// squared deviations representable for very large and very small samples.
class Moments {
  private origin = 0;
  private mean = 0;
  private m2 = 0;
  private scale = 0;

  add(value: number, count: number) {
    if (!Number.isFinite(value)) {
      this.m2 = NaN;
      return;
    }
    const magnitude = Math.abs(value);
    if (this.scale === 0 && magnitude === 0) {
      return;
    }
    if (this.scale === 0 || magnitude > this.scale * 2 ** 450) {
      const scale =
        magnitude >= 2 ** -450 && magnitude <= 2 ** 450
          ? 1
          : 2 ** Math.min(1023, Math.floor(Math.log2(magnitude)));
      const ratio = this.scale / scale;
      this.mean *= ratio;
      this.m2 = this.m2 * ratio * ratio;
      this.scale = scale;
    }
    if (count === 1) {
      this.origin = value;
    }
    const centered = value / this.scale - this.origin / this.scale;
    const delta = centered - this.mean;
    this.mean += delta / count;
    this.m2 += delta * (centered - this.mean);
  }

  result(count: number, ddof: number, stddev: boolean) {
    const variance = this.m2 / (count - ddof);
    if (!stddev) {
      return variance * this.scale * this.scale;
    }
    const deviation = Math.sqrt(variance) * this.scale;
    // Population deviation is bounded by the maximum absolute observation.
    // At that boundary, rounding during rescaling can overflow by one ulp.
    return ddof === 0 ? Math.min(deviation, Number.MAX_VALUE) : deviation;
  }
}

/** Scalar statistics keep constant state. Collection reducers retain only their payload. */
export class Accumulator {
  private rows = 0;
  private valid = 0;
  private value: unknown = null;
  private sum?: RunningSum;
  private moments?: Moments;
  private list?: unknown[];
  private distinct?: Map<string, unknown>;
  constructor(
    readonly op: Reduction,
    readonly ddof = 1,
  ) {
    if (op === "list" || op === "median") {
      this.list = [];
    }
    if (op === "set" || op === "countDistinct") {
      this.distinct = new Map();
    }
  }
  add(x: unknown) {
    this.rows++;
    if (this.op === "list") {
      this.list!.push(x);
      return;
    }
    if (this.op === "first") {
      if (this.rows === 1) {
        this.value = x;
      }
      return;
    }
    if (this.op === "last") {
      this.value = x;
      return;
    }
    if (x == null) {
      return;
    }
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
        ) {
          this.value = x;
        }
        return;
      case "anyValue":
        if (this.valid === 1) {
          this.value = x;
        }
        return;
      case "boolAnd":
      case "boolOr": {
        const v = bool(x);
        if (this.valid === 1) {
          this.value = v;
        } else {
          this.value =
            this.op === "boolAnd" ? this.value && v : this.value || v;
        }
        return;
      }
      default:
        this.addNumeric(x);
    }
  }
  private addNumeric(x: unknown) {
    switch (this.op) {
      case "sum":
      case "mean": {
        if (this.op === "sum" && typeof x === "bigint" && !this.sum) {
          this.value = typeof this.value === "bigint" ? this.value + x : x;
          return;
        }
        if (typeof this.value === "bigint") {
          throw new TypeError("Cannot sum bigint and number values together");
        }
        (this.sum ??= new RunningSum()).add(numberValue(x));
        return;
      }
      case "product": {
        if (this.valid === 1) {
          this.value = typeof x === "bigint" ? x : numberValue(x);
          return;
        }
        if (typeof this.value === "bigint" && typeof x === "bigint") {
          this.value *= x;
        } else {
          const a = numberValue(this.value),
            b = numberValue(x);
          this.value = a * b;
        }
        return;
      }
      case "var":
      case "stddev": {
        (this.moments ??= new Moments()).add(numberValue(x), this.valid);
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
      case "sum":
        return this.sum?.result() ?? this.value;
      case "mean":
        return this.sum?.result(this.valid) ?? null;
      case "var":
      case "stddev": {
        if (this.valid <= this.ddof) {
          return null;
        }
        return this.moments!.result(
          this.valid,
          this.ddof,
          this.op === "stddev",
        );
      }
      default:
        return this.value ?? null;
    }
  }
}
export function reduce(values: readonly unknown[], op: Reduction, ddof = 1) {
  const state = new Accumulator(op, ddof);
  for (const x of values) {
    state.add(x);
  }
  return state.finish();
}
export function checkFraction(fraction: number) {
  if (!(fraction >= 0 && fraction <= 1)) {
    throw new RangeError("Percentile must be in [0, 1]");
  }
}
export function percentile(values: readonly unknown[], fraction: number) {
  checkFraction(fraction);
  const sorted = values
    .filter((x) => x != null)
    .map(numberValue)
    .sort(compare);
  return percentileAt(sorted.length, fraction, (i) => sorted[i]);
}
export function percentileAt(
  count: number,
  fraction: number,
  at: (rank: number) => number,
) {
  if (!count) {
    return null;
  }
  const pos = fraction * (count - 1),
    low = Math.floor(pos);
  const a = at(low),
    weight = pos - low;
  if (weight === 0) {
    return a;
  }
  const b = at(low + 1);
  if (a === b) {
    return a;
  }
  if (weight === 0.5) {
    const sum = a + b;
    return Number.isFinite(sum) ? sum / 2 : a / 2 + b / 2;
  }
  return (a < 0 && b > 0) || !Number.isFinite(a) || !Number.isFinite(b)
    ? a * (1 - weight) + b * weight
    : a + (b - a) * weight;
}
