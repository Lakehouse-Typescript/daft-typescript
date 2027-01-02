import { asExpr, col, type Column, type Expr, type UdfInput } from "./expr.js";
import { embed, type Embedder, type EmbeddingOptions } from "./vectors.js";
import type { DownloadOptions } from "./files.js";
import type { ImageOptions, ImageValue, PixelOptions } from "./images.js";
import type { MediaOptions } from "./media.js";
import type { DocumentOptions } from "./documents.js";

export {
  col,
  lit,
  coalesce,
  concatStr,
  makeList,
  struct,
  when,
  udf,
  batchUdf,
  countRows,
  rowNumber,
  rank,
  denseRank,
  lag,
  lead,
} from "./expr.js";
export const sum = (c: Column) => asExpr(c).sum();
export const product = (c: Column) => asExpr(c).product();
export const count = (c: Column) => asExpr(c).count();
export const countDistinct = (c: Column) => asExpr(c).countDistinct();
export const mean = (c: Column) => asExpr(c).mean();
export const avg = mean;
export const min = (c: Column) => asExpr(c).min();
export const max = (c: Column) => asExpr(c).max();
export const median = (c: Column) => asExpr(c).median();
export const stddev = (c: Column, ddof = 1) => asExpr(c).stddev(ddof);
export const listAgg = (c: Column) => asExpr(c).listAgg();
export const lower = (c: Column) => asExpr(c).str.lower();
export const upper = (c: Column) => asExpr(c).str.upper();
export const length = (c: Column) => asExpr(c).str.length();
export const file = (c: Column) => asExpr(c).file.open();
export const download = (c: Column, options?: DownloadOptions) =>
  asExpr(c).url.download(options);
export const decodeImage = (c: Column, options?: ImageOptions) =>
  asExpr(c).image.decode(options);
export const encodeImage = (
  c: Column,
  format?: "png" | "jpeg",
  quality?: number,
) => asExpr(c).image.encode(format, quality);
export const imageWidth = (c: Column) => asExpr(c).image.width();
export const imageHeight = (c: Column) => asExpr(c).image.height();
export const imageHash = (c: Column) => asExpr(c).image.hash();
export const resize = (c: Column, width: number, height: number) =>
  asExpr(c).image.resize(width, height);
export const crop = (
  c: Column,
  x: number,
  y: number,
  width: number,
  height: number,
) => asExpr(c).image.crop(x, y, width, height);
export const imageToTensor = (c: Column, options?: PixelOptions) =>
  asExpr(c).image.toTensor(options);
export const decodeAudio = (c: Column, options?: MediaOptions) =>
  asExpr(c).audio.decode(options);
export const audioMetadata = (c: Column) => asExpr(c).audio.metadata();
export const decodeVideo = (c: Column, options?: MediaOptions) =>
  asExpr(c).video.decode(options);
export const videoMetadata = (c: Column) => asExpr(c).video.metadata();
export const videoFrames = (
  c: Column,
  options?: Parameters<Expr["video"]["frames"]>[0],
) => asExpr(c).video.frames(options);
export const decodeDocument = (c: Column, options?: DocumentOptions) =>
  asExpr(c).document.decode(options);
export const cosineSimilarity = (a: Column, b: unknown) =>
  asExpr(a).embedding.cosineSimilarity(b);
export const cosineDistance = (a: Column, b: unknown) =>
  asExpr(a).embedding.cosineDistance(b);
export const euclideanDistance = (a: Column, b: unknown) =>
  asExpr(a).embedding.euclideanDistance(b);
export const dotProduct = (a: Column, b: unknown) => asExpr(a).embedding.dot(b);
export const embedText = <Skip extends boolean = true>(
  c: string | Expr<string>,
  model: Embedder<UdfInput<string, Skip>>,
  options?: EmbeddingOptions<Skip>,
) => embed(typeof c === "string" ? col<string>(c) : c, model, options);
export const embedImage = <Skip extends boolean = true>(
  c: string | Expr<ImageValue>,
  model: Embedder<UdfInput<ImageValue, Skip>>,
  options?: EmbeddingOptions<Skip>,
) => embed(typeof c === "string" ? col<ImageValue>(c) : c, model, options);

export {
  countDistinct as count_distinct,
  listAgg as list_agg,
  decodeImage as decode_image,
  encodeImage as encode_image,
  imageWidth as image_width,
  imageHeight as image_height,
  imageToTensor as image_to_tensor,
  imageHash as image_hash,
  cosineSimilarity as cosine_similarity,
  cosineDistance as cosine_distance,
  euclideanDistance as euclidean_distance,
  dotProduct as dot_product,
  embedText as embed_text,
  embedImage as embed_image,
  audioMetadata as audio_metadata,
  videoMetadata as video_metadata,
  videoFrames as video_frames,
};
