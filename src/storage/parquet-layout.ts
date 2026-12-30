import {
  readParquetLayout,
  type RangeFile,
  type ParquetReadOptions,
} from "parquet-typescript";

interface Span {
  offset: number;
  bytes: Uint8Array;
}

// Layout inspection reads the header, trailer and footer. Decoding can ask for
// the same bytes in a larger window that also includes some data pages.
export async function openLayout(
  source: RangeFile,
  signal: AbortSignal | undefined,
  readLimits: ParquetReadOptions["readLimits"],
) {
  const { size } = source;
  let metadata: Span[] = [];
  let budget = readLimits?.readAheadBufferBytes ?? 8 * 1024 * 1024;
  const layout = await readParquetLayout(
    {
      size,
      async read(offset, length, active) {
        const bytes = await source.read(offset, length, active);
        if (length <= budget) {
          // A range adapter may reuse its scratch buffer on the next call.
          metadata.push({ offset, bytes: new Uint8Array(bytes) });
          budget -= length;
        }
        return bytes;
      },
    },
    { signal, readLimits },
  );
  metadata.sort((a, b) => a.offset - b.offset);
  const file: RangeFile = {
    size,
    async read(offset, length, active) {
      if (!metadata.length) {
        return source.read(offset, length, active);
      }
      signal?.throwIfAborted();
      active?.throwIfAborted();
      const end = offset + length;
      const parts: Uint8Array[] = [];
      let pos = offset;
      for (const span of metadata) {
        const start = Math.max(pos, span.offset);
        const stop = Math.min(end, span.offset + span.bytes.length);
        if (start >= stop) {
          continue;
        }
        if (start > pos) {
          parts.push(await source.read(pos, start - pos, active));
        }
        parts.push(
          span.bytes.subarray(start - span.offset, stop - span.offset),
        );
        pos = stop;
      }
      if (!parts.length) {
        // After the opening reads the scan only needs pages and indexes.
        metadata = [];
        return source.read(offset, length, active);
      }
      if (pos < end) {
        parts.push(await source.read(pos, end - pos, active));
      }
      return parts.length === 1 ? parts[0] : Buffer.concat(parts, length);
    },
  };
  return { layout, file };
}
