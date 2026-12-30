import { Tensor } from "pytorch-typescript";
import {
  fixedSizeList,
  timestamp,
  RecordBatch,
  Table,
  recordBatchFromArrays,
  schema as arrowSchema,
  tableToIPC,
  vectorFromArray,
  vectorFromBuffers,
  type DataType,
  writeIPCStream,
  type IPCWriteOptions,
  type Schema,
} from "arrow-typescript";
import {
  context,
  field,
  integer,
  requireColumns,
  type Context,
  type ExecutionOptions,
} from "../core.js";
import { Batch } from "../expr.js";
import type { DataFrame } from "../frame.js";
import { materialize, split } from "../plan.js";
import { save, portable, type WriteOptions } from "./common.js";

export interface ArrowOptions {
  schema?: Schema;
  embeddings?: Record<string, number>;
  signal?: AbortSignal;
}
export interface ArrowStreamOptions
  extends ArrowOptions, ExecutionOptions, IPCWriteOptions {}
export interface WriteArrowOptions extends ArrowStreamOptions, WriteOptions {
  format?: "file" | "stream";
}
export async function toArrow(frame: DataFrame, options: ArrowOptions = {}) {
  checkArrowOptions(options);
  return arrowBatch(await materialize(frame.plan, context(options)), options);
}

export function checkArrowOptions(options: ArrowOptions) {
  if (options.schema && options.embeddings) {
    throw new Error("Specify an Arrow schema or embedding sizes");
  }
  for (const size of Object.values(options.embeddings ?? {})) {
    integer(size, "embedding size", 1);
  }
}

// Pack embeddings once, avoiding an array of boxed numbers for every vector.
function embeddingVector(
  name: string,
  values: unknown[],
  type: Extract<DataType, { kind: "fixedSizeList" }>,
  finite: boolean,
) {
  const size = type.size;
  const invalid = () =>
    new Error(
      `Expected ${size} ${finite ? "finite " : ""}values per embedding in ${name}`,
    );
  const rows = values.map((value) => {
    if (value == null) {
      return null;
    }
    const v = value instanceof Tensor ? value.toArray() : value;
    if (
      (!Array.isArray(v) && !ArrayBuffer.isView(v)) ||
      v instanceof Uint8Array ||
      !("length" in v) ||
      v.length !== size
    ) {
      throw invalid();
    }
    return v as ArrayLike<unknown>;
  });
  const data = new Float32Array(values.length * size);
  const valid = new Uint8Array(Math.ceil(values.length / 8));
  let nulls = 0;
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    if (!row) {
      nulls++;
      continue;
    }
    valid[i >> 3] |= 1 << (i & 7);
    const offset = i * size;
    for (let j = 0; j < size; j++) {
      const x = row[j];
      if (typeof x !== "number") {
        throw invalid();
      }
      data[offset + j] = x;
      if (finite && !Number.isFinite(data[offset + j])) {
        throw invalid();
      }
    }
  }
  return vectorFromBuffers(type, {
    length: values.length,
    nullBitmap: nulls ? valid : undefined,
    children: [vectorFromBuffers("float32", { length: data.length, data })],
  });
}

function arrowColumn(
  name: string,
  values: unknown[],
  options: ArrowOptions,
  expected?: DataType,
) {
  let type = expected;
  if (!type) {
    const inferred = field(name, values);
    const inferredWidth =
      inferred.type === "embedding" ? inferred.shape?.[0] : undefined;
    const width =
      options.embeddings && Object.hasOwn(options.embeddings, name)
        ? options.embeddings[name]
        : inferredWidth;
    if (width != null) {
      type = fixedSizeList(
        "float32",
        integer(width, "embedding size", 1),
        false,
      );
    } else if (inferred.type === "timestamp") {
      type = timestamp("ms", "UTC");
    }
  }
  if (
    typeof type === "object" &&
    type.kind === "fixedSizeList" &&
    type.child.type === "float32" &&
    !type.child.nullable
  ) {
    return embeddingVector(name, values, type, !options.schema);
  }
  if (typeof type === "object" && type.kind === "timestamp") {
    const unit = type.unit;
    return vectorFromArray(
      values.map((x) => {
        if (!(x instanceof Date)) {
          return x;
        }
        const ms = BigInt(x.getTime());
        if (unit === "s") {
          if (ms % 1000n) {
            throw new RangeError("Expected whole seconds in " + name);
          }
          return ms / 1000n;
        }
        return ms * { ms: 1n, us: 1000n, ns: 1000000n }[unit];
      }),
      type,
    );
  }
  if (type === "null" && !options.schema && values.some((v) => v != null)) {
    throw new Error(
      `Column "${name}" was all null in the first batch. Supply an Arrow schema.`,
    );
  }
  return values.map((value) =>
    portable(value, options.schema ? undefined : expected),
  );
}

function arrowRecord(
  b: Batch,
  options: ArrowOptions,
  expected = options.schema,
) {
  const names =
    !b.rows.length && !b.names.length && expected
      ? expected.fields.map((f) => f.name)
      : b.names;
  requireColumns(names, Object.keys(options.embeddings ?? {}));
  if (!names.length && !expected?.fields.length) {
    return new RecordBatch(expected ?? arrowSchema([]), [], b.rows.length);
  }
  const types = new Map(expected?.fields.map((f) => [f.name, f.type]));
  return recordBatchFromArrays(
    Object.fromEntries(
      names.map((name) => [
        name,
        arrowColumn(
          name,
          b.rows.map((r) => r[name]),
          options,
          types.get(name),
        ),
      ]),
    ),
    expected,
  );
}

export function arrowBatch(
  b: Batch,
  options: ArrowOptions,
  expected = options.schema,
) {
  const record = arrowRecord(b, options, expected);
  return new Table(record.schema, [record]);
}

// A zero-row batch carries the names of an empty scan through inference.
async function* arrowRecords(
  frame: DataFrame,
  options: ArrowOptions,
  ctx: Context,
) {
  let names = frame.plan.names ?? [];
  let schema = options.schema;
  let sent = false;
  for await (const input of frame.plan.run(ctx)) {
    ctx.signal?.throwIfAborted();
    names = input.names;
    for (const batch of split(input, ctx)) {
      if (!batch.rows.length) {
        continue;
      }
      const record = arrowRecord(batch, options, schema);
      schema ??= record.schema;
      sent = true;
      yield record;
      ctx.signal?.throwIfAborted();
    }
  }
  ctx.signal?.throwIfAborted();
  if (!sent) {
    yield arrowRecord(new Batch(names, [], ctx), options, schema);
  }
}

/** Empty scans yield one zero-row batch so downstream writers can read the schema. */
export async function* intoArrowBatches(
  frame: DataFrame,
  options: ArrowOptions & ExecutionOptions = {},
) {
  checkArrowOptions(options);
  yield* arrowRecords(frame, options, context(options));
}

/** Encode one IPC stream a batch at a time. A chunk may contain part of a batch. */
export async function* toArrowStream(
  frame: DataFrame,
  options: ArrowStreamOptions = {},
) {
  checkArrowOptions(options);
  const ctx = context(options);
  const source = arrowRecords(frame, options, ctx);
  try {
    // An explicit schema can go on the wire before the source opens.
    let head = options.schema ? undefined : (await source.next()).value;
    const schema = options.schema ?? head!.schema;
    async function* records() {
      if (head?.numRows) {
        yield head;
      }
      head = undefined;
      for await (const batch of source) {
        if (batch.numRows) {
          yield batch;
        }
      }
    }
    for await (const chunk of writeIPCStream(schema, records(), options)) {
      ctx.signal?.throwIfAborted();
      yield chunk;
      ctx.signal?.throwIfAborted();
    }
  } finally {
    // The consumer can stop at the schema, before the writer asks for records.
    await source.return();
  }
}
export async function writeArrow(
  frame: DataFrame,
  path: string,
  options: WriteArrowOptions = {},
) {
  if (options.format === "stream") {
    return save(path, toArrowStream(frame, options), options);
  }
  if (options.format !== undefined && options.format !== "file") {
    throw new TypeError("Expected Arrow format file or stream");
  }
  return save(
    path,
    [tableToIPC(await toArrow(frame, options), "file", options)],
    options,
  );
}
