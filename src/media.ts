import { parseGIF, decompressFrames } from "gifuct-js";
import { integer } from "./core.js";
import { bytes, type DownloadOptions } from "./files.js";
import { dimensions, imageValue, type ImageValue } from "./images.js";

interface AudioBuffer {
  sampleRate: number;
  channels: number;
  samples: Float64Array;
}
interface VideoBuffer {
  width: number;
  height: number;
  frameRate: number;
  frames: Uint8Array[];
  durations?: number[];
}
export interface MediaCodec {
  decode(
    input: Uint8Array,
    options: object,
    select: { audio: boolean; video: boolean },
  ): { audio?: AudioBuffer; video?: VideoBuffer };
}
export interface MediaOptions extends DownloadOptions {
  codec?: MediaCodec;
  maxFrames?: number;
  maxPixels?: number;
  maxSamples?: number;
}
export interface AudioValue extends AudioBuffer {
  kind: "audio";
  duration: number;
}
export interface VideoValue {
  kind: "video";
  width: number;
  height: number;
  frameRate: number;
  duration: number;
  frames: ImageValue[];
  durations: number[];
}
export function audioValue(
  samples: Float64Array,
  sampleRate: number,
  channels = 1,
  maxSamples = 32_000_000,
): AudioValue {
  integer(sampleRate, "sampleRate", 1);
  integer(channels, "channels", 1);
  if (
    samples.length > integer(maxSamples, "maxSamples", 1) ||
    samples.length % channels !== 0
  ) {
    throw new Error("Invalid or excessive audio sample count");
  }
  return {
    kind: "audio",
    sampleRate,
    channels,
    samples,
    duration: samples.length / channels / sampleRate,
  };
}
export function asAudio(value: unknown) {
  if ((value as AudioValue)?.kind !== "audio") {
    throw new Error("Expected decoded audio");
  }
  return value as AudioValue;
}
function wav(data: Uint8Array, maxSamples = 32_000_000) {
  const b = Buffer.from(data.buffer, data.byteOffset, data.byteLength);
  if (
    b.toString("ascii", 0, 4) !== "RIFF" ||
    b.toString("ascii", 8, 12) !== "WAVE"
  ) {
    throw new Error("Expected WAV or an FFmpeg codec");
  }
  let fmt = 0,
    channels = 0,
    rate = 0,
    bits = 0,
    start = 0,
    size = 0;
  for (let pos = 12; pos + 8 <= b.length;) {
    const type = b.toString("ascii", pos, pos + 4),
      len = b.readUInt32LE(pos + 4);
    pos += 8;
    if (pos + len > b.length) {
      throw new Error("Truncated WAV chunk");
    }
    if (type === "fmt " && len >= 16) {
      fmt = b.readUInt16LE(pos);
      channels = b.readUInt16LE(pos + 2);
      rate = b.readUInt32LE(pos + 4);
      bits = b.readUInt16LE(pos + 14);
    } else if (type === "data") {
      start = pos;
      size = len;
    }
    pos += len + (len % 2);
  }
  if (
    !start ||
    !rate ||
    !channels ||
    !(
      (fmt === 1 && [8, 16, 24, 32].includes(bits)) ||
      (fmt === 3 && [32, 64].includes(bits))
    )
  ) {
    throw new Error("Expected PCM or float WAV");
  }
  const stride = bits / 8,
    count = size / stride;
  if (count % channels || count > integer(maxSamples, "maxSamples", 1)) {
    throw new Error("Invalid or excessive audio sample count");
  }
  const samples = new Float64Array(count);
  for (let i = 0; i < count; i++) {
    const at = start + i * stride;
    if (fmt === 3) {
      samples[i] = bits === 32 ? b.readFloatLE(at) : b.readDoubleLE(at);
    } else {
      samples[i] =
        bits === 8
          ? (b[at] - 128) / 128
          : b.readIntLE(at, stride) / 2 ** (bits - 1);
    }
  }
  return audioValue(samples, rate, channels, maxSamples);
}
export async function decodeAudioValue(
  input: unknown,
  options: MediaOptions = {},
  signal?: AbortSignal,
) {
  const data = await bytes(input, options, signal);
  if (!options.codec) {
    return wav(data, options.maxSamples);
  }
  const audio = options.codec.decode(
    data,
    {},
    { audio: true, video: false },
  ).audio;
  if (!audio) {
    throw new Error("Missing audio track");
  }
  return audioValue(
    audio.samples,
    audio.sampleRate,
    audio.channels,
    options.maxSamples,
  );
}
export function encodeWav(audio: AudioValue) {
  const { samples, sampleRate, channels } = audio;
  const b = Buffer.alloc(44 + samples.length * 2);
  b.write("RIFF");
  b.writeUInt32LE(b.length - 8, 4);
  b.write("WAVEfmt ", 8);
  b.writeUInt32LE(16, 16);
  b.writeUInt16LE(1, 20);
  b.writeUInt16LE(channels, 22);
  b.writeUInt32LE(sampleRate, 24);
  b.writeUInt32LE(sampleRate * channels * 2, 28);
  b.writeUInt16LE(channels * 2, 32);
  b.writeUInt16LE(16, 34);
  b.write("data", 36);
  b.writeUInt32LE(samples.length * 2, 40);
  samples.forEach((v, i) =>
    b.writeInt16LE(
      Math.max(-32768, Math.min(32767, Math.round(v * 32768))),
      44 + 2 * i,
    ),
  );
  return new Uint8Array(b);
}
export function resample(audio: AudioValue, rate: number, mono = false) {
  integer(rate, "sampleRate", 1);
  const { channels, samples, sampleRate } = audio,
    n = samples.length / channels;
  const outputChannels = mono ? 1 : channels,
    frames = Math.round((n * rate) / sampleRate);
  if (frames * outputChannels > 32_000_000) {
    throw new Error("Excessive audio sample count");
  }
  const out = new Float64Array(frames * outputChannels);
  for (let i = 0; i < frames; i++) {
    const t = (i * sampleRate) / rate,
      lo = Math.min(n - 1, Math.floor(t)),
      hi = Math.min(n - 1, lo + 1),
      w = t - lo;
    for (let c = 0; c < channels; c++) {
      const x =
        samples[lo * channels + c] * (1 - w) + samples[hi * channels + c] * w;
      out[i * outputChannels + (mono ? 0 : c)] += mono ? x / channels : x;
    }
  }
  return audioValue(out, rate, outputChannels);
}
export function audioSlice(
  audio: AudioValue,
  start: number,
  end = audio.duration,
) {
  if (!(start >= 0 && end >= start)) {
    throw new RangeError("Invalid audio time range");
  }
  const index = (seconds: number) =>
    Math.round(seconds * audio.sampleRate) * audio.channels;
  return audioValue(
    audio.samples.slice(index(start), index(end)),
    audio.sampleRate,
    audio.channels,
  );
}
function checkVideo(
  width: number,
  height: number,
  n: number,
  options: MediaOptions,
) {
  const max = integer(options.maxPixels ?? 48_000_000, "maxPixels", 1);
  dimensions(width, height, max);
  if (
    !n ||
    n > integer(options.maxFrames ?? 1000, "maxFrames", 1) ||
    n * width * height > max
  ) {
    throw new Error("Invalid or excessive video frame count or pixel count");
  }
}
function gif(data: Uint8Array, options: MediaOptions): VideoBuffer {
  if (Buffer.from(data.subarray(0, 3)).toString() !== "GIF") {
    throw new Error("Expected GIF or an FFmpeg codec");
  }
  const parsed = parseGIF(new Uint8Array(data).buffer),
    { width, height } = parsed.lsd;
  const pictures = parsed.frames.filter((f) => "image" in f);
  checkVideo(width, height, pictures.length, options);
  for (const f of pictures) {
    const d = f.image.descriptor;
    if (
      !d.width ||
      !d.height ||
      d.left + d.width > width ||
      d.top + d.height > height
    ) {
      throw new Error("GIF frame exceeds canvas");
    }
  }
  const frames: Uint8Array[] = [],
    durations: number[] = [];
  let canvas = new Uint8Array(width * height * 4);
  for (const frame of decompressFrames(parsed, true)) {
    const { left, top, width: w, height: h } = frame.dims,
      prev = frame.disposalType === 3 ? canvas.slice() : undefined;
    for (let y = 0; y < h; y++) {
      for (let x = 0; x < w; x++) {
        const i = (w * y + x) * 4,
          at = ((top + y) * width + left + x) * 4;
        if (frame.patch[i + 3]) {
          canvas.set(frame.patch.subarray(i, i + 4), at);
        }
      }
    }
    frames.push(canvas.slice());
    durations.push((frame.delay || 100) / 1000);
    if (prev) {
      canvas = prev;
    }
    if (frame.disposalType === 2) {
      for (let y = 0; y < h; y++) {
        const start = ((top + y) * width + left) * 4;
        canvas.fill(0, start, start + w * 4);
      }
    }
  }
  return {
    frames,
    width,
    height,
    durations,
    frameRate: frames.length / durations.reduce((a, b) => a + b, 0),
  };
}
export async function decodeVideoValue(
  input: unknown,
  options: MediaOptions = {},
  signal?: AbortSignal,
): Promise<VideoValue> {
  const data = await bytes(input, options, signal);
  const video = options.codec
    ? options.codec.decode(data, {}, { video: true, audio: false }).video
    : gif(data, options);
  if (!video) {
    throw new Error("Missing video track");
  }
  const { width, height, frameRate } = video;
  checkVideo(width, height, video.frames.length, options);
  const durations = video.durations ?? video.frames.map(() => 1 / frameRate);
  if (
    durations.length !== video.frames.length ||
    durations.some((d) => !(d > 0 && Number.isFinite(d)))
  ) {
    throw new Error("Invalid video timing");
  }
  return {
    kind: "video",
    width,
    height,
    frameRate,
    duration: durations.reduce((a, b) => a + b, 0),
    durations,
    frames: video.frames.map((data) =>
      imageValue(width, height, data, options.maxPixels),
    ),
  };
}
export function asVideo(value: unknown) {
  if ((value as VideoValue)?.kind !== "video") {
    throw new Error("Expected decoded video");
  }
  return value as VideoValue;
}
export function videoFramesValue(
  video: VideoValue,
  options: {
    every?: number;
    start?: number;
    end?: number;
    timestamps?: boolean;
  } = {},
) {
  const every = integer(options.every ?? 1, "every", 1),
    start = options.start ?? 0,
    end = options.end ?? Infinity;
  if (!(start >= 0 && end >= start)) {
    throw new RangeError("Invalid video time range");
  }
  let t = 0,
    index = 0;
  const frames: (
    ImageValue | { frame: ImageValue; timestamp: number; index: number }
  )[] = [];
  video.frames.forEach((frame, i) => {
    if (t >= start && t < end && index++ % every === 0) {
      frames.push(
        options.timestamps ? { frame, timestamp: t, index: i } : frame,
      );
    }
    t += video.durations[i];
  });
  return frames;
}
