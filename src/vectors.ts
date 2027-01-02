import { Tensor, torch, type TensorData } from "pytorch-typescript";
import { integer, listValue, numberValue, type MaybePromise } from "./core.js";
import type { BatchOptions, Expr, UdfInput } from "./expr.js";

export type Vector = readonly number[] | Float32Array | Float64Array | Tensor;
export type Metric =
  "cosine" | "cosineDistance" | "dot" | "euclidean" | "manhattan";
export function tensorValue(x: unknown): Tensor {
  if (x instanceof Tensor) {
    return x;
  }
  if (!Array.isArray(x) && typeof x !== "number" && !ArrayBuffer.isView(x)) {
    throw new Error("Expected tensor data");
  }
  return new Tensor(x as TensorData);
}
function components(x: unknown) {
  if (x instanceof Tensor) {
    if (x.ndim !== 1) {
      throw new Error("Expected a one-dimensional tensor");
    }
    return x.data;
  }
  if (x instanceof Float32Array || x instanceof Float64Array) {
    return x;
  }
  return listValue(x).map(numberValue);
}
function embeddingComponents(x: unknown, size?: number) {
  const values = components(x);
  if (
    !values.length ||
    (size != null && values.length !== integer(size, "dimensions", 1))
  ) {
    throw new Error("Embedding dimensions must match and be positive");
  }
  return values;
}
export function embeddingValue(x: unknown, size?: number) {
  const output = new Float32Array(embeddingComponents(x, size));
  if (!output.every(Number.isFinite)) {
    throw new Error("Embedding values must be finite");
  }
  return output;
}
type Components = ReturnType<typeof components>;
const MIN_NORMAL = 2 ** -1022;

function maxMagnitude(values: Components) {
  let scale = 0;
  for (let i = 0; i < values.length; i++) {
    scale = Math.max(scale, Math.abs(values[i]));
  }
  return scale;
}

function distance(x: Components, y: Components, manhattan: boolean) {
  let total = 0;
  for (let i = 0; i < x.length; i++) {
    const l = x[i],
      r = y[i];
    if (!Number.isFinite(l) || !Number.isFinite(r)) {
      throw new Error("Expected finite vector elements");
    }
    const d = l - r;
    total += manhattan ? Math.abs(d) : d * d;
  }
  if (manhattan) {
    return total;
  }
  if (total >= MIN_NORMAL && Number.isFinite(total)) {
    return Math.sqrt(total);
  }

  // Squaring an extreme difference can overflow or round it to zero.
  let scale = 0;
  for (let i = 0; i < x.length; i++) {
    scale = Math.max(scale, Math.abs(x[i] - y[i]));
  }
  if (!scale || !Number.isFinite(scale)) {
    return scale;
  }
  total = 0;
  for (let i = 0; i < x.length; i++) {
    total += ((x[i] - y[i]) / scale) ** 2;
  }
  return Math.sqrt(total) * scale;
}

function residual(a: number, b: number, sum: number) {
  return Math.abs(a) >= Math.abs(b) ? a - sum + b : b - sum + a;
}

// Finite binary64 values are integer multiples of 2^-1074. When products
// overflow or underflow, accumulate in 2^-2148 units and round once, including subnormals.
function wideDot(x: Components, y: Components) {
  const view = new DataView(new ArrayBuffer(8));
  function units(value: number) {
    if (!Number.isFinite(value)) {
      throw new Error("Expected finite vector elements");
    }
    view.setFloat64(0, Math.abs(value));
    const bits = view.getBigUint64(0),
      exponent = bits >> 52n,
      mantissa = bits & ((1n << 52n) - 1n);
    const n = exponent ? ((1n << 52n) + mantissa) << (exponent - 1n) : mantissa;
    return value < 0 ? -n : n;
  }
  let sum = 0n;
  for (let i = 0; i < x.length; i++) {
    sum += units(x[i]) * units(y[i]);
  }
  const magnitude = sum < 0n ? -sum : sum;
  const shift = BigInt(Math.max(1074, magnitude.toString(2).length - 53));
  const high = magnitude >> shift,
    rest = magnitude - (high << shift),
    half = 1n << (shift - 1n);
  const rounded =
    rest > half || (rest === half && high & 1n) ? high + 1n : high;
  return (sum < 0n ? -1 : 1) * Number(rounded) * 2 ** (Number(shift) - 2148);
}

function dotProduct(x: Components, y: Components) {
  let dot = 0,
    correction = 0;
  for (let i = 0; i < x.length; i++) {
    const term = x[i] * y[i],
      next = dot + term;
    if (Math.abs(term) < MIN_NORMAL && x[i] && y[i]) {
      return wideDot(x, y);
    }
    correction += residual(dot, term, next);
    dot = next;
  }
  // Non-finite inputs also produce a non-finite sum. The wide path checks each one.
  return Number.isFinite(dot) ? dot + correction : wideDot(x, y);
}

export function similarity(a: unknown, b: unknown, metric: Metric = "cosine") {
  const x = components(a),
    y = components(b);
  if (!x.length || x.length !== y.length) {
    throw new Error("Vector dimensions must match and be positive");
  }
  if (metric === "euclidean" || metric === "manhattan") {
    return distance(x, y, metric === "manhattan");
  }

  if (metric === "dot") {
    return dotProduct(x, y);
  }

  let dot = 0,
    correction = 0,
    xx = 0,
    yy = 0;
  for (let i = 0; i < x.length; i++) {
    const l = x[i],
      r = y[i];
    if (!Number.isFinite(l) || !Number.isFinite(r)) {
      throw new Error("Expected finite vector elements");
    }
    const term = l * r,
      next = dot + term;
    correction += residual(dot, term, next);
    dot = next;
    xx += l * l;
    yy += r * r;
  }

  // Common embeddings fit directly. Rescale each direction independently when
  // squaring a Float64 component or multiplying the norms loses its magnitude.
  const product = xx * yy;
  if (
    xx < MIN_NORMAL ||
    yy < MIN_NORMAL ||
    product < MIN_NORMAL ||
    !Number.isFinite(product)
  ) {
    const sx = maxMagnitude(x),
      sy = maxMagnitude(y);
    if (!sx || !sy) {
      return null;
    }
    dot = xx = yy = correction = 0;
    for (let i = 0; i < x.length; i++) {
      const l = x[i] / sx,
        r = y[i] / sy;
      const term = l * r,
        next = dot + term;
      correction += residual(dot, term, next);
      dot = next;
      xx += l * l;
      yy += r * r;
    }
  }
  const cosine = Math.max(
    -1,
    Math.min(1, (dot + correction) / Math.sqrt(xx * yy)),
  );
  return metric === "cosine" ? cosine : 1 - cosine;
}

function unitVector(values: Components) {
  const scale = maxMagnitude(values);
  if (!Number.isFinite(scale)) {
    throw new Error("Embedding values must be finite");
  }
  const output = new Float32Array(values.length);
  if (!scale) {
    return output;
  }
  let squares = 0;
  for (let i = 0; i < values.length; i++) {
    squares += (values[i] / scale) ** 2;
  }
  const norm = Math.sqrt(squares);
  for (let i = 0; i < values.length; i++) {
    output[i] = values[i] / scale / norm;
  }
  return output;
}
export function normalize(x: unknown) {
  return unitVector(embeddingComponents(x));
}
export interface EmbeddingOptions<
  Skip extends boolean = boolean,
> extends BatchOptions<Skip> {
  dimensions?: number;
  normalize?: boolean;
}
export type Embedder<T> = (
  batch: T[],
  signal?: AbortSignal,
) => MaybePromise<readonly Vector[]>;
export function embed<T, Skip extends boolean = true>(
  input: Expr<T>,
  model: Embedder<UdfInput<T, Skip>>,
  options: EmbeddingOptions<Skip> = {},
) {
  return input.mapBatches(async (batch, signal) => {
    const output = await model(batch, signal);
    return output.map((v) =>
      options.normalize
        ? unitVector(embeddingComponents(v, options.dimensions))
        : embeddingValue(v, options.dimensions),
    );
  }, options);
}
export interface TensorModel {
  forward(batch: Tensor): Tensor;
}
export function infer(
  input: Expr,
  model: TensorModel | ((batch: Tensor) => Tensor),
  options: BatchOptions = {},
) {
  return input.mapBatches((values) => {
    const result = torch.noGrad(() => {
      const batch = torch.stack(values.map(tensorValue), 0);
      return typeof model === "function" ? model(batch) : model.forward(batch);
    });
    if (result.ndim === 0 || result.shape[0] !== values.length) {
      throw new Error("Expected one model output per row");
    }
    return values.map((_, i) => result.select(0, i).detach());
  }, options);
}
