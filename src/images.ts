import { PNG } from "pngjs";
import jpeg from "jpeg-js";
import { Tensor } from "pytorch-typescript";
import { integer } from "./core.js";
import { bytes, type DownloadOptions } from "./files.js";

export interface Raster {
  width: number;
  height: number;
  data: Uint8Array;
}
export interface ImageValue extends Raster {
  kind: "image";
  mode: "RGBA";
}
export interface ImageCodec {
  decode(bytes: Uint8Array, options: { maxPixels: number }): Raster;
  Image: {
    fromRGBA(
      width: number,
      height: number,
      data: Uint8Array,
    ): {
      encode(format: "png" | "jpeg", options: { quality: number }): Uint8Array;
    };
  };
}
export interface ImageOptions extends DownloadOptions {
  maxPixels?: number;
  codec?: ImageCodec;
}
export interface PixelOptions {
  layout?: "HWC" | "CHW";
  normalize?: boolean;
  channels?: 1 | 3 | 4;
}
export function dimensions(
  width: number,
  height: number,
  maxPixels = 16_777_216,
) {
  integer(width, "width", 1);
  integer(height, "height", 1);
  integer(maxPixels, "maxPixels", 1);
  if (width * height > maxPixels) {
    throw new RangeError(`Image exceeds maxPixels (${maxPixels})`);
  }
}
export function imageValue(
  width: number,
  height: number,
  data: Uint8Array,
  maxPixels?: number,
): ImageValue {
  dimensions(width, height, maxPixels);
  if (!(data instanceof Uint8Array) || data.length !== width * height * 4) {
    throw new Error("Expected packed RGBA8 pixels");
  }
  return { kind: "image", mode: "RGBA", width, height, data };
}
export function asImage(x: unknown) {
  if (!x || typeof x !== "object" || !("kind" in x) || x.kind !== "image") {
    throw new TypeError("Expected a decoded image");
  }
  return x as ImageValue;
}
export async function decodeImageValue(
  value: unknown,
  options: ImageOptions = {},
  signal?: AbortSignal,
): Promise<ImageValue> {
  const input = await bytes(value, options, signal),
    max = options.maxPixels ?? 16_777_216;
  integer(max, "maxPixels", 1);
  let raster: Raster;
  if (options.codec) {
    raster = options.codec.decode(input, { maxPixels: max });
  } else if (input[0] === 137 && input.length >= 24) {
    const buf = Buffer.from(input.buffer, input.byteOffset, input.byteLength);
    dimensions(buf.readUInt32BE(16), buf.readUInt32BE(20), max);
    raster = PNG.sync.read(buf);
  } else if (input[0] === 255 && input[1] === 216) {
    raster = jpeg.decode(input, {
      useTArray: true,
      maxResolutionInMP: max / 1e6,
      tolerantDecoding: false,
    });
  } else {
    throw new Error(
      "Expected PNG or JPEG. Supply an ImageMagick codec for additional formats.",
    );
  }
  return imageValue(
    raster.width,
    raster.height,
    new Uint8Array(raster.data),
    max,
  );
}
export function encodeImageValue(
  image: ImageValue,
  format: "png" | "jpeg" = "png",
  quality = 90,
  codec?: ImageCodec,
) {
  if (!["png", "jpeg"].includes(format)) {
    throw new Error("Expected png or jpeg");
  }
  if (integer(quality, "quality", 1) > 100) {
    throw new RangeError("Quality must be between 1 and 100");
  }
  if (codec) {
    return codec.Image.fromRGBA(image.width, image.height, image.data).encode(
      format,
      { quality },
    );
  }
  if (format === "jpeg") {
    return new Uint8Array(jpeg.encode(image, quality).data);
  }
  const png = new PNG({ width: image.width, height: image.height });
  png.data = Buffer.from(image.data);
  return new Uint8Array(PNG.sync.write(png));
}
export function cropValue(
  image: ImageValue,
  x: number,
  y: number,
  width: number,
  height: number,
) {
  dimensions(width, height);
  integer(x, "x");
  integer(y, "y");
  if (x + width > image.width || y + height > image.height) {
    throw new RangeError("Crop extends beyond image");
  }
  const data = new Uint8Array(width * height * 4);
  for (let row = 0; row < height; row++) {
    const start = ((y + row) * image.width + x) * 4;
    data.set(image.data.subarray(start, start + width * 4), row * width * 4);
  }
  return imageValue(width, height, data);
}
export function resizeValue(
  image: ImageValue,
  width: number,
  height: number,
  filter: "nearest" | "bilinear" = "bilinear",
) {
  dimensions(width, height);
  const data = new Uint8Array(width * height * 4);
  for (let y = 0; y < height; y++) {
    for (let x = 0; x < width; x++) {
      const sx = Math.max(0, ((x + 0.5) * image.width) / width - 0.5),
        sy = Math.max(0, ((y + 0.5) * image.height) / height - 0.5);
      const at = (x: number, y: number) =>
        (Math.min(image.height - 1, y) * image.width +
          Math.min(image.width - 1, x)) *
        4;
      const dest = (y * width + x) * 4;
      if (filter === "nearest") {
        const offset = at(Math.round(sx), Math.round(sy));
        data.set(image.data.subarray(offset, offset + 4), dest);
        continue;
      }
      const x0 = Math.floor(sx),
        y0 = Math.floor(sy),
        dx = sx - x0,
        dy = sy - y0;
      const offsets = [
        at(x0, y0),
        at(x0 + 1, y0),
        at(x0, y0 + 1),
        at(x0 + 1, y0 + 1),
      ];
      const weights = [
        (1 - dx) * (1 - dy),
        dx * (1 - dy),
        (1 - dx) * dy,
        dx * dy,
      ];
      // Premultiply to prevent transparent pixels from tinting the visible edge.
      let alpha = 0,
        red = 0,
        green = 0,
        blue = 0;
      for (let k = 0; k < 4; k++) {
        const i = offsets[k],
          a = weights[k] * image.data[i + 3];
        alpha += a;
        red += image.data[i] * a;
        green += image.data[i + 1] * a;
        blue += image.data[i + 2] * a;
      }
      if (alpha > 0) {
        data[dest] = Math.round(red / alpha);
        data[dest + 1] = Math.round(green / alpha);
        data[dest + 2] = Math.round(blue / alpha);
        data[dest + 3] = Math.round(alpha);
      }
    }
  }
  return imageValue(width, height, data);
}
function luma(data: Uint8Array, i: number) {
  return 0.299 * data[i] + 0.587 * data[i + 1] + 0.114 * data[i + 2];
}
export function grayscale(image: ImageValue) {
  const data = new Uint8Array(image.data);
  for (let i = 0; i < data.length; i += 4) {
    data[i] = data[i + 1] = data[i + 2] = Math.round(luma(data, i));
  }
  return imageValue(image.width, image.height, data);
}
export function imageHashValue(image: ImageValue) {
  const { data } = resizeValue(image, 9, 8);
  let hash = 0n;
  for (let y = 0; y < 8; y++) {
    for (let x = 0; x < 8; x++) {
      const i = (9 * y + x) * 4;
      hash = (hash << 1n) | BigInt(luma(data, i) > luma(data, i + 4));
    }
  }
  return hash.toString(16).padStart(16, "0");
}
export function pixels(image: ImageValue, options: PixelOptions = {}) {
  const { width, height, data } = image,
    { channels = 3, layout = "HWC", normalize = false } = options;
  const out = new Float32Array(width * height * channels);
  for (let p = 0; p < width * height; p++) {
    for (let c = 0; c < channels; c++) {
      const x = channels === 1 ? luma(data, p * 4) : data[p * 4 + c];
      out[layout === "HWC" ? p * channels + c : c * width * height + p] =
        normalize ? x / 255 : x;
    }
  }
  return new Tensor(out).reshape(
    layout === "HWC" ? [height, width, channels] : [channels, height, width],
  );
}
