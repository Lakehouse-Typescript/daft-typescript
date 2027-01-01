import * as parquet from "parquet-typescript";
import { localFile, type RangeSource } from "./ranges.js";
import {
  streamParquet,
  writeParquetStream,
  type ParquetType,
  type ParquetFileLayout,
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
  type Row,
  type ExecutionOptions,
} from "../core.js";
import { Batch } from "../expr.js";
import { DataFrame } from "../frame.js";
import { FileRef, paths } from "../files.js";
import { batches, materialize } from "../plan.js";
import { save, portable, type WriteOptions } from "./common.js";
import { toParquetStream } from "./parquet-stream.js";
import { openLayout } from "./parquet-layout.js";

export interface WriteParquetOptions
  extends WriteOptions, ExecutionOptions, ParquetStreamWriteOptions {
  schema?: ParquetSchema;
}
export interface ReadParquetOptions extends ParquetReadOptions {
  /** Select top-level fields by name. */
  columns?: readonly string[];
  timestamps?: "ticks" | "date";
  /** Select the unit for legacy INT96 timestamps. Modern TIMESTAMP annotations keep their units. */
  int96Unit?: "us" | "ns";
}
/** A single Parquet file. The caller owns any supplied range reader. */
export type ParquetSource =
  string | Uint8Array | ArrayBuffer | RangeFile | RangeSource;
/** Start a fresh file listing for each action. Iteration stops when the scan closes. */
export type ParquetSourceFactory = (options: {
  signal?: AbortSignal;
}) => AsyncIterable<ParquetSource>;
export type ParquetInput =
  ParquetSource | readonly ParquetSource[] | ParquetSourceFactory;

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
  if (schema) {
    return save(path, toParquetStream(frame, { ...rest, schema }), options);
  }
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
    if (value instanceof Date) {
      return BigInt(value.getTime()) * 1000n;
    }
    if (Array.isArray(value)) {
      return value.map(ticks);
    }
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
  if (input instanceof ArrayBuffer) {
    input = new Uint8Array(input);
  }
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
        if (!(bytes instanceof Uint8Array) || bytes.byteLength !== length) {
          throw new Error(
            `Expected ${length} Parquet bytes at offset ${offset}`,
          );
        }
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
    if (Array.isArray(input)) {
      yield* input;
    } else {
      yield input as ParquetSource;
    }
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
      yield* localFile(name, signal);
    }
  }
}

function parquetLimit(limit: number | bigint | undefined) {
  if (limit === undefined) {
    return;
  }
  if (typeof limit !== "bigint") {
    return BigInt(integer(limit, "limit"));
  }
  if (limit < 0n || limit >= 1n << 63n) {
    throw new RangeError("limit must fit a nonnegative signed 64-bit integer");
  }
  return limit;
}

type TimestampField = { name: string; scale: bigint };
function timestampFields(
  layout: ParquetFileLayout,
  names: string[],
  int96Unit: "us" | "ns",
) {
  const times: TimestampField[] = [];
  const selected = new Set(names);
  for (const { element } of layout.tree.children) {
    const { name, logical_type: logical, converted_type: converted } = element;
    if (!selected.has(name)) {
      continue;
    }
    if (
      logical?.type !== "TIMESTAMP" &&
      element.type !== "INT96" &&
      converted !== "TIMESTAMP_MICROS" &&
      converted !== "TIMESTAMP_MILLIS"
    ) {
      continue;
    }
    const nanos =
      element.type === "INT96"
        ? int96Unit === "ns"
        : logical?.type === "TIMESTAMP" && logical.unit === "NANOS";
    times.push({ name, scale: nanos ? 1_000_000n : 1_000n });
  }
  return times;
}

function convertDates(b: Batch, times: TimestampField[]) {
  for (const { name, scale } of times) {
    for (const row of b.rows) {
      if (row[name] == null) {
        continue;
      }
      const time = BigInt(row[name] as bigint);
      // BigInt division truncates toward zero. Use the containing millisecond.
      let millis = time / scale;
      if (time < 0n && time % scale !== 0n) {
        millis--;
      }
      const date = new Date(Number(millis));
      if (!Number.isFinite(date.getTime())) {
        throw new RangeError("Timestamp outside the Date range");
      }
      row[name] = date;
    }
  }
}

function readLimit(limit: number | bigint | undefined, maxRows?: number) {
  const requested = parquetLimit(limit);
  if (maxRows === undefined || !Number.isSafeInteger(maxRows)) {
    return requested;
  }
  return requested === undefined || maxRows < requested
    ? BigInt(maxRows)
    : requested;
}

export function readParquet(
  input: ParquetInput,
  options: ReadParquetOptions = {},
) {
  return new DataFrame({
    label: "Parquet scan",
    parents: [],
    async *run(ctx, maxRows) {
      let previous: string[] | undefined,
        remaining = readLimit(options.limit, maxRows);
      const signal =
        options.signal && ctx.signal
          ? AbortSignal.any([options.signal, ctx.signal])
          : (options.signal ?? ctx.signal);
      for await (const source of parquetFiles(input, signal)) {
        const { layout, file } = await openLayout(
          source,
          signal,
          options.readLimits,
        );
        const fields = layout.tree.children.map((child) => child.element.name);
        if (options.columns) {
          requireColumns(fields, options.columns);
        }
        const names = unique(ctx.projection ?? options.columns ?? fields);
        requireColumns(options.columns ?? fields, names);
        if (previous && key(previous) !== key(names)) {
          throw new Error("Parquet file schemas differ");
        }
        previous = names;
        const { timestamps, int96Unit, ...readOptions } = options;
        // Older Parquet readers only expose microseconds and reject unknown options.
        const unit =
          int96Unit ??
          ("int96Units" in parquet && timestamps !== "date" ? "ns" : "us");
        const rows = streamParquet(file, {
          ...readOptions,
          ...(unit !== "us" && { int96Unit: unit }),
          columns: names,
          signal,
          limit: remaining,
        });
        if (ctx.schemaOnly || remaining === 0n) {
          yield new Batch(names, [], ctx);
          return;
        }
        const times =
          timestamps === "date" ? timestampFields(layout, names, unit) : [];
        for await (const b of batches(rows, ctx, names)) {
          convertDates(b, times);
          yield b;
          if (remaining != null) {
            remaining -= BigInt(b.rows.length);
            if (remaining <= 0n) {
              return;
            }
          }
        }
      }
      if (!previous && options.columns) {
        const fields = unique(options.columns);
        const names = unique(ctx.projection ?? fields);
        requireColumns(fields, names);
        yield new Batch(names, [], ctx);
      }
    },
  });
}
