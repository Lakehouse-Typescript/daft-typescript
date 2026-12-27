import { type Expr, type BatchOptions } from "./expr.js";
import { integer } from "./core.js";
import { asFile, bytes, type DownloadOptions } from "./files.js";
import {
  asImage,
  cropValue,
  decodeImageValue,
  encodeImageValue,
  grayscale,
  imageHashValue,
  pixels,
  resizeValue,
  type ImageOptions,
  type ImageCodec,
  type PixelOptions,
} from "./images.js";
import {
  asAudio,
  asVideo,
  audioSlice,
  decodeAudioValue,
  decodeVideoValue,
  encodeWav,
  resample,
  videoFramesValue,
  type MediaOptions,
} from "./media.js";
import {
  asDocument,
  chunkText,
  decodeDocumentValue,
  type DocumentOptions,
} from "./documents.js";
import {
  embeddingValue,
  infer,
  normalize,
  similarity,
  tensorValue,
  type Metric,
  type TensorModel,
} from "./vectors.js";

export function mediaNamespaces(input: Expr) {
  const download = (options: DownloadOptions = {}) =>
    input.map((x, signal) => bytes(x, options, signal), options);
  const distance = (other: unknown, metric: Metric) =>
    input.zip(other, (x, y) => similarity(x, y, metric));
  return {
    url: { download },
    file: {
      open: () => input.apply(asFile),
      path: () => input.apply((x) => asFile(x).path),
      mimeType: () => input.apply((x) => asFile(x).mimeType),
      size: (options: DownloadOptions = {}) =>
        input.map((x, signal) => asFile(x).size(signal), options),
      read: download,
    },
    image: {
      decode: (options: ImageOptions = {}) =>
        input.map((x, signal) => decodeImageValue(x, options, signal), options),
      encode: (
        format: "png" | "jpeg" = "png",
        quality = 90,
        codec?: ImageCodec,
      ) =>
        input.apply((x) =>
          encodeImageValue(asImage(x), format, quality, codec),
        ),
      width: () => input.apply((x) => asImage(x).width),
      height: () => input.apply((x) => asImage(x).height),
      resize: (
        width: number,
        height: number,
        filter?: "nearest" | "bilinear",
      ) => input.apply((x) => resizeValue(asImage(x), width, height, filter)),
      crop: (left: number, top: number, width: number, height: number) =>
        input.apply((x) => cropValue(asImage(x), left, top, width, height)),
      grayscale: () => input.apply((x) => grayscale(asImage(x))),
      hash: () => input.apply((x) => imageHashValue(asImage(x))),
      toTensor: (options: PixelOptions = {}) =>
        input.apply((x) => pixels(asImage(x), options)),
    },
    audio: {
      decode: (options: MediaOptions = {}) =>
        input.map((x, signal) => decodeAudioValue(x, options, signal), options),
      encodeWav: () => input.apply((x) => encodeWav(asAudio(x))),
      resample: (sampleRate: number, mono = false) =>
        input.apply((x) => resample(asAudio(x), sampleRate, mono)),
      slice: (start: number, end?: number) =>
        input.apply((x) => audioSlice(asAudio(x), start, end)),
      samples: () => input.apply((x) => asAudio(x).samples),
      metadata: () =>
        input.apply((x) => {
          const { sampleRate, channels, duration, samples } = asAudio(x);
          return {
            sampleRate,
            channels,
            duration,
            frames: samples.length / channels,
          };
        }),
      rms: () =>
        input.apply((x) => {
          const samples = asAudio(x).samples;
          return samples.length
            ? Math.sqrt(samples.reduce((a, v) => a + v * v, 0) / samples.length)
            : null;
        }),
    },
    video: {
      decode: (options: MediaOptions = {}) =>
        input.map((x, signal) => decodeVideoValue(x, options, signal), options),
      metadata: () =>
        input.apply((x) => {
          const { width, height, duration, frameRate, frames } = asVideo(x);
          return { width, height, duration, frameRate, frames: frames.length };
        }),
      frames: (options?: Parameters<typeof videoFramesValue>[1]) =>
        input.apply((x) => videoFramesValue(asVideo(x), options)),
      frame: (index: number) =>
        input.apply(
          (x) => asVideo(x).frames.at(integer(index, "index")) ?? null,
        ),
    },
    document: {
      decode: (options: DocumentOptions = {}) =>
        input.map(
          (x, signal) => decodeDocumentValue(x, options, signal),
          options,
        ),
      text: () => input.apply((x) => asDocument(x).text),
      pages: () => input.apply((x) => asDocument(x).pages),
      chunks: (size?: number, overlap?: number) =>
        input.apply((x) => chunkText(asDocument(x).text, size, overlap)),
    },
    embedding: {
      cast: (dimensions?: number) =>
        input.apply((x) => embeddingValue(x, dimensions)),
      normalize: () => input.apply(normalize),
      cosineSimilarity: (other: unknown) => distance(other, "cosine"),
      cosineDistance: (other: unknown) => distance(other, "cosineDistance"),
      dot: (other: unknown) => distance(other, "dot"),
      euclideanDistance: (other: unknown) => distance(other, "euclidean"),
      manhattanDistance: (other: unknown) => distance(other, "manhattan"),
    },
    tensor: {
      cast: () => input.apply(tensorValue),
      shape: () => input.apply((x) => [...tensorValue(x).shape]),
      reshape: (shape: number[]) =>
        input.apply((x) => tensorValue(x).reshape(shape)),
      flatten: () => input.apply((x) => tensorValue(x).flatten()),
      toList: () => input.apply((x) => tensorValue(x).toArray()),
      infer: (
        model: TensorModel | Parameters<typeof infer>[1],
        options?: BatchOptions,
      ) => infer(input, model, options),
    },
  };
}
