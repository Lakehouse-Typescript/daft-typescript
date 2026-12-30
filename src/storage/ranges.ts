import { open } from "node:fs/promises";
import { localPath } from "../files.js";
import type { RangeFile } from "parquet-typescript";

export interface RangeSource {
  readonly size: number;
  readRange(
    offset: number,
    length: number,
    signal?: AbortSignal,
  ): Uint8Array | Promise<Uint8Array>;
}

// Tie the handle to the scan so a preview or a failed decode releases it too.
export async function* localFile(
  path: string,
  signal?: AbortSignal,
): AsyncGenerator<RangeFile> {
  const handle = await open(localPath(path), "r");
  try {
    const info = await handle.stat();
    if (!info.isFile()) {
      throw new Error("Expected a regular file");
    }
    yield {
      size: info.size,
      async read(offset, length) {
        const bytes = new Uint8Array(length);
        let pos = 0;
        while (pos < length) {
          signal?.throwIfAborted();
          const { bytesRead } = await handle.read(
            bytes,
            pos,
            length - pos,
            offset + pos,
          );
          if (!bytesRead) {
            throw new Error("Truncated file");
          }
          pos += bytesRead;
        }
        signal?.throwIfAborted();
        return bytes;
      },
    };
  } finally {
    await handle.close();
  }
}
