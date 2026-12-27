import { Tensor, torch, type TensorData } from "pytorch-typescript";
import { integer, listValue, numberValue, type MaybePromise } from "./core.js";
import type { BatchOptions, Expr } from "./expr.js";

export type Vector = readonly number[] | Float32Array | Float64Array | Tensor;
export type Metric =
  "cosine" | "cosineDistance" | "dot" | "euclidean" | "manhattan";
export function tensorValue(x: unknown): Tensor {
  if (x instanceof Tensor) return x;
  if (!Array.isArray(x) && typeof x !== "number" && !ArrayBuffer.isView(x))
    throw new Error("Expected tensor data");
  return new Tensor(x as TensorData);
}
function components(x: unknown) {
  if (x instanceof Tensor) {
    if (x.ndim !== 1) throw new Error("Expected a one-dimensional tensor");
    return x.data;
  }
  if (x instanceof Float32Array || x instanceof Float64Array) return x;
  return listValue(x).map(numberValue);
}
export function embeddingValue(x: unknown, size?: number) {
  const values = components(x);
  if (
    !values.length ||
    (size != null && values.length !== integer(size, "dimensions", 1))
  )
    throw new Error("Embedding dimensions must match and be positive");
  const output = new Float32Array(values);
  if (!output.every(Number.isFinite))
    throw new Error("Embedding values must be finite");
  return output;
}
export function similarity(a: unknown, b: unknown, metric: Metric = "cosine") {
  const x = components(a),
    y = components(b);
  if (!x.length || x.length !== y.length)
    throw new Error("Vector dimensions must match and be positive");
  let dot = 0,
    xx = 0,
    yy = 0,
    distance = 0;
  for (let i = 0; i < x.length; i++) {
    const l = x[i],
      r = y[i];
    if (!Number.isFinite(l) || !Number.isFinite(r))
      throw new Error("Expected finite vector elements");
    dot += l * r;
    xx += l * l;
    yy += r * r;
    distance += metric === "manhattan" ? Math.abs(l - r) : (l - r) ** 2;
  }
  if (metric === "dot") return dot;
  if (metric === "euclidean") return Math.sqrt(distance);
  if (metric === "manhattan") return distance;
  if (!xx || !yy) return null;
  const cosine = Math.max(-1, Math.min(1, dot / Math.sqrt(xx * yy)));
  return metric === "cosine" ? cosine : 1 - cosine;
}
export function normalize(x: unknown) {
  const values = embeddingValue(x),
    length = Math.sqrt(similarity(values, values, "dot")!);
  return length ? values.map((v) => v / length) : values;
}
export interface EmbeddingOptions extends BatchOptions {
  dimensions?: number;
  normalize?: boolean;
}
export type Embedder<T> = (
  batch: T[],
  signal?: AbortSignal,
) => MaybePromise<readonly Vector[]>;
export function embed<T>(
  input: Expr<T>,
  model: Embedder<T>,
  options: EmbeddingOptions = {},
) {
  return input.mapBatches(async (batch, signal) => {
    const output = await model(batch, signal);
    return output.map((v) => {
      const x = embeddingValue(v, options.dimensions);
      return options.normalize ? normalize(x) : x;
    });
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
    if (result.ndim === 0 || result.shape[0] !== values.length)
      throw new Error("Expected one model output per row");
    return values.map((_, i) => result.select(0, i).detach());
  }, options);
}
