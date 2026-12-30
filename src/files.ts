import { glob, open, stat } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { extname } from "node:path";
import { integer, stringValue, type OnError } from "./core.js";

export interface DownloadOptions {
  maxBytes?: number;
  timeoutMs?: number;
  onError?: OnError;
  signal?: AbortSignal;
}
export type Paths = string | readonly string[];
export function localPath(path: string) {
  return path.startsWith("file:") ? fileURLToPath(path) : path;
}
export async function* paths(patterns: Paths) {
  for (const pattern of typeof patterns === "string" ? [patterns] : patterns) {
    if (/^https?:\/\//i.test(pattern)) {
      yield pattern;
      continue;
    }
    const path = localPath(pattern);
    if (!/[*?[{}]/.test(path)) {
      yield path;
      continue;
    }
    const found: string[] = [];
    for await (const file of glob(path)) {
      if ((await stat(file)).isFile()) {
        found.push(file);
      }
    }
    if (!found.length) {
      throw new Error(`No files matched ${pattern}`);
    }
    yield* found.sort();
  }
}
const mime: Record<string, string> = {
  png: "image/png",
  jpg: "image/jpeg",
  jpeg: "image/jpeg",
  gif: "image/gif",
  webp: "image/webp",
  wav: "audio/wav",
  flac: "audio/flac",
  mp3: "audio/mpeg",
  mp4: "video/mp4",
  avi: "video/x-msvideo",
  txt: "text/plain",
  md: "text/markdown",
  html: "text/html",
  json: "application/json",
  pdf: "application/pdf",
  csv: "text/csv",
  parquet: "application/vnd.apache.parquet",
};
export function guessMimeType(path: string) {
  const extension = extname(path.split(/[?#]/)[0]).slice(1).toLowerCase();
  return Object.hasOwn(mime, extension)
    ? mime[extension]
    : "application/octet-stream";
}
export class FileRef {
  readonly kind = "file";
  readonly path: string;
  constructor(path: string | URL) {
    this.path = path instanceof URL ? path.href : stringValue(path);
  }
  get mimeType() {
    return guessMimeType(this.path);
  }
  get remote() {
    return /^https?:\/\//i.test(this.path);
  }
  async size(signal?: AbortSignal) {
    if (!this.remote) {
      return (await stat(localPath(this.path))).size;
    }
    const res = await fetch(this.path, { method: "HEAD", signal });
    if (!res.ok) {
      throw new Error(`HTTP ${res.status} reading file metadata`);
    }
    const n = res.headers.get("content-length");
    return n == null ? null : Number(n);
  }
  async read(options: DownloadOptions = {}): Promise<Uint8Array> {
    const limit = integer(options.maxBytes ?? 128 * 1024 * 1024, "maxBytes");
    const timeout = AbortSignal.timeout(
      integer(options.timeoutMs ?? 30000, "timeoutMs", 1),
    );
    const signal = options.signal
      ? AbortSignal.any([timeout, options.signal])
      : timeout;
    signal.throwIfAborted();
    function check(n: number) {
      if (n > limit) {
        throw new RangeError(`File exceeds maxBytes (${limit})`);
      }
    }
    if (!this.remote) {
      const handle = await open(localPath(this.path), "r");
      try {
        const info = await handle.stat();
        if (!info.isFile()) {
          throw new Error("Expected a regular file");
        }
        check(info.size);
        const data = new Uint8Array(info.size);
        let read = 0;
        while (read < data.length) {
          signal.throwIfAborted();
          const { bytesRead } = await handle.read(
            data,
            read,
            data.length - read,
            read,
          );
          if (!bytesRead) {
            throw new Error("File truncated while reading");
          }
          read += bytesRead;
        }
        return data;
      } finally {
        await handle.close();
      }
    }
    const res = await fetch(this.path, { signal });
    if (!res.ok) {
      await res.body?.cancel();
      throw new Error(`HTTP ${res.status} downloading file`);
    }
    if (Number(res.headers.get("content-length")) > limit) {
      await res.body?.cancel();
      check(Infinity);
    }
    const chunks: Uint8Array[] = [];
    let n = 0;
    if (res.body) {
      for await (const part of res.body) {
        n += part.length;
        check(n);
        chunks.push(part);
      }
    }
    return new Uint8Array(Buffer.concat(chunks, n));
  }
}
export function asFile(value: unknown) {
  return value instanceof FileRef
    ? value
    : new FileRef(value instanceof URL ? value : stringValue(value));
}
export async function bytes(
  value: unknown,
  options: DownloadOptions = {},
  signal?: AbortSignal,
): Promise<Uint8Array> {
  if (value instanceof Uint8Array) {
    return value;
  }
  if (value instanceof ArrayBuffer) {
    return new Uint8Array(value);
  }
  return asFile(value).read({
    ...options,
    signal:
      options.signal && signal
        ? AbortSignal.any([options.signal, signal])
        : (signal ?? options.signal),
  });
}
