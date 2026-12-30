import {
  openIPCFile,
  openIPCFileAsync,
  tableFromIPC,
  type IPCFile,
  type AsyncIPCFile,
  type IPCReadLimits,
  type IPCFileReadOptions,
} from "arrow-typescript";
import { unique, type Row, type Context } from "../core.js";
import { Batch } from "../expr.js";
import { DataFrame } from "../frame.js";
import { FileRef } from "../files.js";
import { localFile, type RangeSource } from "./ranges.js";

interface PositionedSource {
  readonly size: number;
  readAt(
    offset: number,
    length: number,
    signal?: AbortSignal,
  ): Uint8Array | Promise<Uint8Array>;
}

/** IPC files support positioned reads. Paths and byte views also accept IPC streams. */
export type ArrowSource =
  string | Uint8Array | ArrayBuffer | RangeSource | PositionedSource;
export interface ReadArrowOptions extends IPCReadLimits {
  signal?: AbortSignal;
  /** Maximum simultaneous range requests for each file. */
  maxConcurrentReads?: number;
}

const magic = Buffer.from("ARROW1");
type RecordSource = Pick<
  IPCFile | AsyncIPCFile,
  "schema" | "numRecordBatches" | "readBatch"
>;

function isFile(bytes: Uint8Array) {
  return magic.equals(bytes.subarray(0, magic.length));
}

function openRanges(
  reader: RangeSource | PositionedSource,
  options: IPCFileReadOptions,
  signal?: AbortSignal,
) {
  return openIPCFileAsync(
    {
      size: reader.size,
      async readAt(offset, length) {
        signal?.throwIfAborted();
        try {
          return "readRange" in reader
            ? await reader.readRange(offset, length, signal)
            : await reader.readAt(offset, length, signal);
        } finally {
          signal?.throwIfAborted();
        }
      },
    },
    options,
  );
}

async function* openSource(
  source: ArrowSource,
  options: IPCFileReadOptions,
  signal?: AbortSignal,
): AsyncGenerator<RecordSource> {
  signal?.throwIfAborted();
  if (typeof source === "string") {
    const ref = new FileRef(source);
    if (!ref.remote) {
      for await (const file of localFile(source, signal)) {
        if (
          file.size >= magic.length &&
          isFile(await file.read(0, magic.length))
        ) {
          yield await openRanges(
            { size: file.size, readAt: file.read },
            options,
            signal,
          );
          return;
        }
      }
    }
    source = await ref.read({ signal });
  }
  if (source instanceof ArrayBuffer) {
    source = new Uint8Array(source);
  }
  if (!(source instanceof Uint8Array)) {
    yield await openRanges(source, options, signal);
  } else if (isFile(source)) {
    yield openIPCFile(source, options);
  } else {
    const table = tableFromIPC(source, options);
    yield {
      schema: table.schema,
      numRecordBatches: table.batches.length,
      readBatch: (i) => table.batches[i],
    };
  }
}

async function* readBatches(
  file: RecordSource,
  ctx: Context,
  remaining: number,
) {
  const names = unique(file.schema.fields.map((f) => f.name));
  if (ctx.schemaOnly) {
    yield new Batch(names, [], ctx);
    return;
  }
  let rows: Row[] = [];
  let sent = false;
  for (let i = 0; i < file.numRecordBatches; i++) {
    ctx.signal?.throwIfAborted();
    const record = await file.readBatch(i);
    ctx.signal?.throwIfAborted();
    for (const row of record) {
      rows.push(row);
      remaining--;
      if (rows.length === ctx.batchSize || !remaining) {
        yield new Batch(names, rows, ctx);
        if (!remaining) {
          return;
        }
        ctx.signal?.throwIfAborted();
        sent = true;
        rows = [];
      }
    }
  }
  if (rows.length || !sent) {
    yield new Batch(names, rows, ctx);
  }
}

/** Range readers remain owned by the caller. Each action opens a fresh scan. */
export function readArrow(source: ArrowSource, options: ReadArrowOptions = {}) {
  return new DataFrame({
    label: "Arrow IPC scan",
    parents: [],
    async *run(ctx, maxRows = Infinity) {
      const { signal: scanSignal, ...limits } = options;
      const signal =
        scanSignal && ctx.signal
          ? AbortSignal.any([scanSignal, ctx.signal])
          : (scanSignal ?? ctx.signal);
      const readOptions = { ...limits, columns: ctx.projection };
      try {
        for await (const file of openSource(source, readOptions, signal)) {
          yield* readBatches(file, { ...ctx, signal }, maxRows);
        }
      } finally {
        signal?.throwIfAborted();
      }
    },
  });
}
