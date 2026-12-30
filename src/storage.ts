import type { LanceDataset as Dataset } from "lance-typescript";
import { link, open, rename, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { stringify } from "csv-stringify/sync";
import { Tensor } from "pytorch-typescript";
import {
  fixedSizeList,
  timestamp,
  RecordBatch,
  Table,
  recordBatchFromArrays,
  schema as arrowSchema,
  tableFromIPC,
  tableToIPC,
  vectorFromArray,
  vectorFromBuffers,
  type DataType,
  writeIPCStream,
  type IPCWriteOptions,
  type Schema,
} from "arrow-typescript";
import {
  readParquetLayout,
  streamParquet,
  writeParquetStream,
  type ParquetType,
  type ParquetSchema,
  type ParquetReadOptions,
  type ParquetStreamWriteOptions,
  type RangeFile,
} from "parquet-typescript";
import {
  context,
  field,
  integer,
  key,
  namesOf,
  requireColumns,
  unique,
  type Context,
  type ExecutionOptions,
  type Row,
} from "./core.js";
import { Batch } from "./expr.js";
import { DataFrame } from "./frame.js";
import { FileRef, paths } from "./files.js";
import { batches, materialize, split } from "./plan.js";

// A literal-only projection still needs the physical row count. Some file
// readers represent zero selected columns as zero rows.
function scanColumns(ctx: Context) {
  return ctx.projection?.length ? ctx.projection : undefined;
}

interface WriteOptions {
  overwrite?: boolean;
  signal?: AbortSignal;
}
export interface WriteCsvOptions extends WriteOptions, ExecutionOptions {
  delimiter?: string;
  header?: boolean;
}
export interface WriteJsonOptions extends WriteOptions, ExecutionOptions {
  format?: "array" | "lines";
}
export interface WriteParquetOptions
  extends WriteOptions, ParquetStreamWriteOptions {
  schema?: ParquetSchema;
}
export interface ReadParquetOptions extends ParquetReadOptions {
  timestamps?: "ticks" | "date";
}
/** A single Parquet file. The caller owns any supplied range reader. */
export type ParquetSource =
  | string
  | Uint8Array
  | ArrayBuffer
  | RangeFile
  | {
      readonly size: number;
      readRange(
        offset: number,
        length: number,
        signal?: AbortSignal,
      ): Uint8Array | Promise<Uint8Array>;
    };
/** Start a fresh file listing for each action. Iteration stops when the scan closes. */
export type ParquetSourceFactory = (options: {
  signal?: AbortSignal;
}) => AsyncIterable<ParquetSource>;
type ParquetInput =
  ParquetSource | readonly ParquetSource[] | ParquetSourceFactory;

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
async function save(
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
    if (options.overwrite) await rename(tmp, path);
    else await link(tmp, path);
    return path;
  } finally {
    await rm(tmp, { force: true });
  }
}
function portable(value: unknown, inferred?: DataType): unknown {
  if (value instanceof Tensor) return value.toArray();
  // Buffer.toJSON runs before a JSON replacer. Expose the same byte range
  // as other binary columns so nested buffers take the base64 path too.
  if (Buffer.isBuffer(value))
    return new Uint8Array(value.buffer, value.byteOffset, value.byteLength);
  if (ArrayBuffer.isView(value) && !(value instanceof Uint8Array))
    return Array.from(value as unknown as ArrayLike<number>);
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
        if (fields && !child)
          throw new Error(
            `Unexpected nested field "${k}". Supply an Arrow schema with all fields.`,
          );
        return [k, portable(v, child?.type)];
      }),
    );
  }
  return value;
}
function jsonRow(row: Row) {
  return JSON.stringify(portable(row), (_, v) =>
    typeof v === "bigint"
      ? String(v)
      : v instanceof Uint8Array
        ? Buffer.from(v).toString("base64")
        : v,
  );
}
export async function writeJson(
  frame: DataFrame,
  path: string,
  options: WriteJsonOptions = {},
) {
  async function* chunks() {
    const array = options.format === "array";
    let first = true;
    if (array) yield "[";
    for await (const rows of frame.intoBatches(options)) {
      const text = rows.map(jsonRow).join(array ? "," : "\n");
      yield array ? (first ? "" : ",") + text : text + "\n";
      first = false;
    }
    if (array) yield "]\n";
  }
  return save(path, chunks(), options);
}
export async function writeCsv(
  frame: DataFrame,
  path: string,
  options: WriteCsvOptions = {},
) {
  async function* chunks() {
    let first = true;
    for await (const b of frame.plan.run(context(options))) {
      const records = b.rows.map((r) => b.names.map((n) => r[n]));
      if (first && options.header !== false) records.unshift(b.names);
      first = false;
      yield stringify(records, {
        delimiter: options.delimiter ?? ",",
        // Keep a one-field null row distinct from a blank physical line.
        quoted_empty: b.names.length === 1,
        quoted_match: /^\uFEFF/,
        cast: { boolean: (x) => String(x), date: (d) => d.toISOString() },
      });
    }
  }
  return save(path, chunks(), options);
}

function parquetType(name: string, values: unknown[]): ParquetType {
  const valid = values.filter((x) => x != null),
    type = field(name, valid).type;
  switch (type) {
    case "bool":
      return "boolean";
    case "binary":
    case "string":
      return type;
    case "bigint":
      return "long";
    case "timestamp":
      return "timestamptz";
    case "float":
      return "double";
    case "int":
      return valid.every((v) => Number(v) >= -(2 ** 31) && Number(v) < 2 ** 31)
        ? "int"
        : "double";
    case "null":
      return "string";
    case "list":
      return { type: "list", element: parquetType(name + "[]", valid.flat()) };
    case "struct": {
      const rows = valid as Row[];
      return {
        type: "struct",
        fields: namesOf(rows).map((n) => ({
          name: n,
          type: parquetType(
            name + "." + n,
            rows.map((r) => r[n]),
          ),
        })),
      };
    }
    default:
      throw new Error(
        `Supply a Parquet schema or encode column "${name}" (${type}) before writing`,
      );
  }
}
export async function writeParquet(
  frame: DataFrame,
  path: string,
  options: WriteParquetOptions = {},
) {
  const { schema, ...rest } = options;
  if (schema)
    return save(
      path,
      writeParquetStream(schema, frame.iterRows(options), rest),
      options,
    );
  const b = await materialize(frame.plan, context(options));
  const rows = b.rows.map((r) => portable(r) as Row);
  const fields = b.names.map((name) => ({
    name,
    type: parquetType(
      name,
      rows.map((r) => r[name]),
    ),
  }));
  function ticks(value: unknown): unknown {
    if (value instanceof Date) return BigInt(value.getTime()) * 1000n;
    if (Array.isArray(value)) return value.map(ticks);
    if (
      value &&
      typeof value === "object" &&
      Object.getPrototypeOf(value) === Object.prototype
    ) {
      return Object.fromEntries(
        Object.entries(value).map(([n, v]) => [n, ticks(v)]),
      );
    }
    return value;
  }
  return save(
    path,
    writeParquetStream(
      fields,
      rows.map((r) => ticks(r) as Row),
      rest,
    ),
    options,
  );
}
function parquetFile(
  input: Exclude<ParquetSource, string>,
  signal?: AbortSignal,
): RangeFile {
  if (input instanceof ArrayBuffer) input = new Uint8Array(input);
  if (input instanceof Uint8Array) {
    const bytes = input;
    return {
      size: bytes.byteLength,
      async read(offset, length) {
        return bytes.subarray(offset, offset + length);
      },
    };
  }
  const size = integer(input.size, "Parquet source size");
  return {
    size,
    async read(offset, length, request) {
      const active =
        request && signal && request !== signal
          ? AbortSignal.any([signal, request])
          : (request ?? signal);
      active?.throwIfAborted();
      try {
        const bytes =
          "readRange" in input
            ? await input.readRange(offset, length, active)
            : await input.read(offset, length, active);
        if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length)
          throw new Error(
            `Expected ${length} Parquet bytes at offset ${offset}`,
          );
        return bytes;
      } finally {
        active?.throwIfAborted();
      }
    },
  };
}

async function* parquetSources(
  input: ParquetInput,
  signal?: AbortSignal,
): AsyncGenerator<ParquetSource> {
  signal?.throwIfAborted();
  if (typeof input !== "function") {
    if (Array.isArray(input)) yield* input;
    else yield input as ParquetSource;
    return;
  }
  let pending: AsyncIterator<ParquetSource> | undefined;
  try {
    const cursor = input({ signal })[Symbol.asyncIterator]();
    pending = cursor;
    for (;;) {
      signal?.throwIfAborted();
      const item = await cursor.next();
      if (item.done) {
        pending = undefined;
        return;
      }
      yield item.value;
    }
  } finally {
    // A rejected next() leaves a custom listing open. Its cleanup can also
    // finish normally after cancellation, with only part of the data read.
    try {
      await pending?.return?.();
    } finally {
      signal?.throwIfAborted();
    }
  }
}

async function* parquetFiles(
  input: ParquetInput,
  signal?: AbortSignal,
): AsyncGenerator<RangeFile> {
  for await (const source of parquetSources(input, signal)) {
    signal?.throwIfAborted();
    if (typeof source !== "string") {
      yield parquetFile(source, signal);
      signal?.throwIfAborted();
      continue;
    }
    for await (const name of paths(source)) {
      signal?.throwIfAborted();
      const ref = new FileRef(name);
      if (ref.remote) {
        yield parquetFile(await ref.read({ signal }), signal);
        continue;
      }
      const handle = await open(name, "r");
      try {
        yield {
          size: (await handle.stat()).size,
          async read(offset, length) {
            const buf = new Uint8Array(length);
            let pos = 0;
            while (pos < length) {
              signal?.throwIfAborted();
              const { bytesRead } = await handle.read(
                buf,
                pos,
                length - pos,
                offset + pos,
              );
              if (!bytesRead) throw new Error("Truncated Parquet file");
              pos += bytesRead;
            }
            return buf;
          },
        };
      } finally {
        await handle.close();
      }
    }
  }
}

function parquetLimit(limit: number | bigint | undefined) {
  if (limit === undefined) return;
  if (typeof limit !== "bigint") return BigInt(integer(limit, "limit"));
  if (limit < 0n || limit >= 1n << 63n)
    throw new RangeError("limit must fit a nonnegative signed 64-bit integer");
  return limit;
}

export function readParquet(
  input: ParquetInput,
  options: ReadParquetOptions = {},
) {
  return new DataFrame({
    label: "Parquet scan",
    parents: [],
    async *run(ctx) {
      let previous: string[] | undefined,
        remaining = parquetLimit(options.limit);
      const signal =
        options.signal && ctx.signal
          ? AbortSignal.any([options.signal, ctx.signal])
          : (options.signal ?? ctx.signal);
      for await (const file of parquetFiles(input, signal)) {
        const layout = await readParquetLayout(file, {
          signal,
          readLimits: options.readLimits,
        });
        const fields = layout.tree.children.map((child) => child.element.name);
        if (options.columns) requireColumns(fields, options.columns);
        const names = unique(scanColumns(ctx) ?? options.columns ?? fields);
        requireColumns(options.columns ?? fields, names);
        if (previous && key(previous) !== key(names))
          throw new Error("Parquet file schemas differ");
        previous = names;
        const { timestamps, ...readOptions } = options;
        const rows = streamParquet(file, {
          ...readOptions,
          columns: names,
          signal,
          limit: remaining,
        });
        if (ctx.schemaOnly || remaining === 0n) {
          yield new Batch(names, [], ctx);
          return;
        }
        const times: { name: string; scale: bigint }[] = [];
        if (timestamps === "date") {
          const selected = new Set(names);
          for (const { element } of layout.tree.children) {
            const {
              name,
              logical_type: logical,
              converted_type: converted,
            } = element;
            if (!selected.has(name)) continue;
            if (
              logical?.type !== "TIMESTAMP" &&
              element.type !== "INT96" &&
              converted !== "TIMESTAMP_MICROS" &&
              converted !== "TIMESTAMP_MILLIS"
            )
              continue;
            // The reader normalizes millisecond and INT96 values to microseconds.
            const nanos =
              logical?.type === "TIMESTAMP" && logical.unit === "NANOS";
            times.push({ name, scale: nanos ? 1_000_000n : 1_000n });
          }
        }
        for await (const b of batches(rows, ctx, names)) {
          for (const { name, scale } of times)
            for (const row of b.rows) {
              if (row[name] == null) continue;
              const time = BigInt(row[name] as bigint);
              // BigInt division truncates toward zero. Use the containing millisecond.
              let millis = time / scale;
              if (time < 0n && time % scale !== 0n) millis--;
              const date = new Date(Number(millis));
              if (!Number.isFinite(date.getTime()))
                throw new RangeError("Timestamp outside the Date range");
              row[name] = date;
            }
          yield b;
          if (remaining != null) {
            remaining -= BigInt(b.rows.length);
            if (remaining <= 0n) return;
          }
        }
      }
      if (!previous && options.columns) {
        const fields = unique(options.columns);
        const names = unique(scanColumns(ctx) ?? fields);
        requireColumns(fields, names);
        yield new Batch(names, [], ctx);
      }
    },
  });
}
export async function toArrow(frame: DataFrame, options: ArrowOptions = {}) {
  checkArrowOptions(options);
  return arrowBatch(await materialize(frame.plan, context(options)), options);
}

function checkArrowOptions(options: ArrowOptions) {
  if (options.schema && options.embeddings)
    throw new Error("Specify an Arrow schema or embedding sizes");
  for (const size of Object.values(options.embeddings ?? {}))
    integer(size, "embedding size", 1);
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
    if (value == null) return null;
    const v = value instanceof Tensor ? value.toArray() : value;
    if (
      (!Array.isArray(v) && !ArrayBuffer.isView(v)) ||
      v instanceof Uint8Array ||
      !("length" in v) ||
      v.length !== size
    )
      throw invalid();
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
      if (typeof x !== "number") throw invalid();
      data[offset + j] = x;
      if (finite && !Number.isFinite(data[offset + j])) throw invalid();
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
    const width =
      options.embeddings && Object.hasOwn(options.embeddings, name)
        ? options.embeddings[name]
        : inferred.type === "embedding"
          ? inferred.shape?.[0]
          : undefined;
    if (width != null)
      type = fixedSizeList(
        "float32",
        integer(width, "embedding size", 1),
        false,
      );
    else if (inferred.type === "timestamp") type = timestamp("ms", "UTC");
  }
  if (
    typeof type === "object" &&
    type.kind === "fixedSizeList" &&
    type.child.type === "float32" &&
    !type.child.nullable
  )
    return embeddingVector(name, values, type, !options.schema);
  if (typeof type === "object" && type.kind === "timestamp") {
    const unit = type.unit;
    return vectorFromArray(
      values.map((x) => {
        if (!(x instanceof Date)) return x;
        const ms = BigInt(x.getTime());
        if (unit === "s") {
          if (ms % 1000n)
            throw new RangeError("Expected whole seconds in " + name);
          return ms / 1000n;
        }
        return ms * { ms: 1n, us: 1000n, ns: 1000000n }[unit];
      }),
      type,
    );
  }
  if (type === "null" && !options.schema && values.some((v) => v != null))
    throw new Error(
      `Column "${name}" was all null in the first batch. Supply an Arrow schema.`,
    );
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
  if (!names.length && !expected?.fields.length)
    return new RecordBatch(expected ?? arrowSchema([]), [], b.rows.length);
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

function arrowBatch(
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
      if (!batch.rows.length) continue;
      const record = arrowRecord(batch, options, schema);
      schema ??= record.schema;
      sent = true;
      yield record;
      ctx.signal?.throwIfAborted();
    }
  }
  ctx.signal?.throwIfAborted();
  if (!sent) yield arrowRecord(new Batch(names, [], ctx), options, schema);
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
      if (head?.numRows) yield head;
      head = undefined;
      for await (const batch of source) if (batch.numRows) yield batch;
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
  if (options.format === "stream")
    return save(path, toArrowStream(frame, options), options);
  if (options.format !== undefined && options.format !== "file")
    throw new TypeError("Expected Arrow format file or stream");
  return save(
    path,
    [tableToIPC(await toArrow(frame, options), "file", options)],
    options,
  );
}
/** Scan a path or a stable in-memory IPC file or stream. */
export function readArrow(source: string | Uint8Array | ArrayBuffer) {
  return new DataFrame({
    label: "Arrow IPC scan",
    parents: [],
    async *run(ctx) {
      const bytes =
        typeof source === "string"
          ? await new FileRef(source).read({ signal: ctx.signal })
          : source;
      ctx.signal?.throwIfAborted();
      // Arrow retains the physical row count even when no columns are selected.
      const table = tableFromIPC(bytes, { columns: ctx.projection });
      const names = unique(table.schema.fields.map((f) => f.name));
      if (!table.numRows || ctx.schemaOnly) {
        yield new Batch(names, [], ctx);
        return;
      }
      // A record batch produces fresh rows with precisely the selected fields.
      // Rechunk across Arrow boundaries without a promise and copy per row.
      let rows: Row[] = [];
      for (const record of table.batches) {
        ctx.signal?.throwIfAborted();
        for (const row of record) {
          rows.push(row);
          if (rows.length === ctx.batchSize) {
            yield new Batch(names, rows, ctx);
            ctx.signal?.throwIfAborted();
            rows = [];
          }
        }
      }
      if (rows.length) yield new Batch(names, rows, ctx);
    },
  });
}
export type WriteLanceOptions = ArrowOptions &
  ExecutionOptions &
  (
    | { mode?: "create" | "append"; key?: never }
    | { mode: "resume"; key: string }
  );

type ResumeKey = string | bigint | number;

/** The ID column in the last committed snapshot doubles as the replay checkpoint. */
async function unseenRows(batch: Batch, key: string, dataset?: Dataset) {
  requireColumns(batch.names, [key]);
  const pending = new Map<ResumeKey, Row>();
  for (const row of batch.rows) {
    const id = row[key];
    if (
      typeof id !== "string" &&
      typeof id !== "bigint" &&
      !(typeof id === "number" && Number.isSafeInteger(id))
    )
      throw new TypeError(
        "Lance resume keys must be strings, bigints or safe integers",
      );
    if (!pending.has(id)) pending.set(id, row);
  }
  if (dataset) {
    const field = dataset.schema.find((f) => f.parentId < 0 && f.name === key);
    if (!field) throw new Error("Missing Lance resume column " + key);
    for await (const ids of dataset.scanBatches([field.id], {
      predicate: {
        fieldId: field.id,
        operator: "in",
        values: [...pending.keys()],
      },
      signal: batch.ctx.signal,
      batchSize: batch.ctx.batchSize,
    })) {
      for (const row of ids) pending.delete(row[key] as ResumeKey);
      if (!pending.size) break;
    }
  }
  return new Batch(batch.names, [...pending.values()], batch.ctx);
}

export async function writeLance(
  frame: DataFrame,
  path: string,
  options: WriteLanceOptions = {},
) {
  const ctx = context(options);
  const mode = options.mode ?? "create";
  if (!["create", "append", "resume"].includes(mode))
    throw new TypeError("Expected Lance mode create, append or resume");
  if (
    mode === "resume"
      ? typeof options.key !== "string" || !options.key
      : options.key !== undefined
  )
    throw new TypeError("Specify a key column for Lance resume mode only");
  checkArrowOptions(options);
  const { createLanceDataset, appendLanceDataset, LanceDataset, LanceError } =
    await import("lance-typescript");
  const { NodeLanceStorage } = await import("lance-typescript/node");
  const storage = new NodeLanceStorage(path);
  let dataset: Dataset | undefined;
  if (mode !== "create") {
    try {
      dataset = await LanceDataset.open(storage);
    } catch (error) {
      if (
        mode !== "resume" ||
        !(error instanceof LanceError) ||
        error.lanceCode !== "NOT_FOUND"
      )
        throw error;
    }
  }
  let schema = options.schema;
  let names = frame.plan.names ?? [];
  for await (const input of frame.plan.run(ctx)) {
    ctx.signal?.throwIfAborted();
    names = input.names;
    for (let i = 0; i < input.rows.length; i += ctx.batchSize) {
      let batch = new Batch(names, input.rows.slice(i, i + ctx.batchSize), ctx);
      if (options.mode === "resume")
        batch = await unseenRows(batch, options.key, dataset);
      if (!batch.rows.length) continue;
      const table = arrowBatch(batch, options, schema);
      schema ??= table.schema;
      if (options.mode === "resume") {
        const key = options.key;
        const ids = table.getChild(key);
        if (!ids || batch.rows.some((row, i) => ids.get(i) !== row[key]))
          throw new TypeError(
            "The Arrow schema must preserve Lance resume keys exactly",
          );
      }
      ctx.signal?.throwIfAborted();
      // Prevent a concurrent commit between probing IDs and appending the missing rows.
      dataset = dataset
        ? await appendLanceDataset(storage, table, {
            expectedVersion: dataset.version,
            signal: ctx.signal,
          })
        : await createLanceDataset(storage, table);
      ctx.signal?.throwIfAborted();
    }
  }
  ctx.signal?.throwIfAborted();
  if (dataset) return dataset;
  if (options.mode === "resume") requireColumns(names, [options.key]);
  return createLanceDataset(
    storage,
    arrowBatch(new Batch(names, [], ctx), options),
  );
}
export interface LanceReadOptions {
  columns?: string[];
  nearest?: {
    column: string;
    query: number[] | Float32Array;
    k: number;
    metric?: "l2" | "cosine" | "dot";
  };
}
export function readLance(path: string, options: LanceReadOptions = {}) {
  return new DataFrame({
    label: "Lance scan",
    parents: [],
    async *run(ctx) {
      const { LanceDataset } = await import("lance-typescript");
      const { NodeLanceStorage } = await import("lance-typescript/node");
      const dataset = await LanceDataset.open(new NodeLanceStorage(path));
      const fields = dataset.schema.filter((f) => f.parentId < 0);
      const all = fields.map((f) => f.name);
      if (options.columns) requireColumns(all, options.columns);
      const names = unique(
        options.nearest
          ? (options.columns ?? all)
          : (scanColumns(ctx) ?? options.columns ?? all),
      );
      requireColumns(options.columns ?? all, names);
      const ids = names.map((n) => fields.find((f) => f.name === n)!.id);
      if (options.nearest) {
        const { column, query, k, metric } = options.nearest;
        requireColumns(all, [column]);
        const result = await dataset.searchVector(
          fields.find((f) => f.name === column)!.id,
          query,
          { fieldIds: ids, k: integer(k, "k", 1), metric, signal: ctx.signal },
        );
        yield* batches(
          result,
          ctx,
          result.schema.fields.map((f) => f.name),
        );
        return;
      }
      async function* rows() {
        for await (const batch of dataset.scanBatches(ids, {
          signal: ctx.signal,
        }))
          yield* batch;
      }
      yield* batches(rows(), ctx, names);
    },
  });
}
