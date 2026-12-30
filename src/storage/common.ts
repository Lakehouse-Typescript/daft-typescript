import { link, open, rename, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { Tensor } from "pytorch-typescript";
import type { DataType } from "arrow-typescript";

export interface WriteOptions {
  overwrite?: boolean;
  signal?: AbortSignal;
}
export async function save(
  path: string,
  chunks: AsyncIterable<Uint8Array | string> | Iterable<Uint8Array | string>,
  options: WriteOptions,
) {
  const tmp = path + "." + randomUUID() + ".tmp";
  const handle = await open(tmp, "wx");
  try {
    try {
      for await (const chunk of chunks) {
        options.signal?.throwIfAborted();
        await handle.writeFile(chunk);
      }
    } finally {
      await handle.close();
    }
    options.signal?.throwIfAborted();
    if (options.overwrite) {
      await rename(tmp, path);
    } else {
      await link(tmp, path);
    }
    return path;
  } finally {
    await rm(tmp, { force: true });
  }
}
export function portable(value: unknown, inferred?: DataType): unknown {
  if (value instanceof Tensor) {
    return value.toArray();
  }
  // Buffer.toJSON runs before a JSON replacer. Expose the same byte range
  // as other binary columns so nested buffers take the base64 path too.
  if (Buffer.isBuffer(value)) {
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  }
  if (ArrayBuffer.isView(value) && !(value instanceof Uint8Array)) {
    return Array.from(value as unknown as ArrayLike<number>);
  }
  if (Array.isArray(value)) {
    const child =
      typeof inferred === "object" && "child" in inferred
        ? inferred.child.type
        : undefined;
    return value.map((x) => portable(x, child));
  }
  if (
    value &&
    typeof value === "object" &&
    (Object.getPrototypeOf(value) === Object.prototype ||
      Object.getPrototypeOf(value) === null)
  ) {
    const fields =
      typeof inferred === "object" && inferred.kind === "struct"
        ? inferred.fields
        : undefined;
    return Object.fromEntries(
      Object.entries(value).map(([k, v]) => {
        const child = fields?.find((f) => f.name === k);
        if (fields && !child) {
          throw new Error(
            `Unexpected nested field "${k}". Supply an Arrow schema with all fields.`,
          );
        }
        return [k, portable(v, child?.type)];
      }),
    );
  }
  return value;
}
