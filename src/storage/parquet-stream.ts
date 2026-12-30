import {
  writeParquetStream,
  type ParquetSchema,
  type ParquetStreamWriteOptions,
  type ParquetType,
} from "parquet-typescript";
import { Tensor } from "pytorch-typescript";
import type { ExecutionOptions, Row } from "../core.js";
import type { DataFrame } from "../frame.js";

export interface ParquetStreamOptions
  extends ExecutionOptions, ParquetStreamWriteOptions {
  /** Supply the output fields up front so the first row group can be sent immediately. */
  schema: ParquetSchema;
}

// A byte view can be a binary column or a list of pixel values. Follow the
// declared field, including lists inside structs, and keep source rows intact.
function listValues(value: unknown, type: ParquetType): unknown {
  if (value == null || typeof type === "string") {
    return value;
  }
  if (type.type === "list") {
    if (value instanceof Tensor) {
      return value.toArray();
    }
    if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
      return Array.from(value as unknown as ArrayLike<unknown>);
    }
    if (Array.isArray(value) && typeof type.element === "object") {
      return value.map((item) => listValues(item, type.element));
    }
  } else if (
    type.type === "struct" &&
    typeof value === "object" &&
    !Array.isArray(value)
  ) {
    return listFields(value as Row, type.fields);
  } else if (type.type === "map" && typeof type.value === "object") {
    if (value instanceof Map) {
      return new Map(
        Array.from(value, ([k, v]) => [k, listValues(v, type.value)]),
      );
    }
    if (Array.isArray(value)) {
      return value.map((pair) =>
        Array.isArray(pair) && pair.length === 2
          ? [pair[0], listValues(pair[1], type.value)]
          : pair,
      );
    }
  }
  return value;
}

function listFields(row: Row, fields: ParquetSchema) {
  let output = row;
  for (const { name, type } of fields) {
    if (typeof type === "object" && Object.hasOwn(row, name)) {
      const old = row[name];
      const value = listValues(old, type);
      if (value !== old) {
        if (output === row) {
          output = { ...row };
        }
        output[name] = value;
      }
    }
  }
  return output;
}

async function* rows(frame: DataFrame, options: ParquetStreamOptions) {
  const fields = options.schema.filter(({ type }) => typeof type === "object");
  for await (const batch of frame.intoBatches(options)) {
    for (const row of batch) {
      options.signal?.throwIfAborted();
      yield fields.length ? listFields(row, fields) : row;
    }
  }
}

/** Produce one Parquet file as an async sequence of byte chunks. */
export async function* toParquetStream(
  frame: DataFrame,
  options: ParquetStreamOptions,
): AsyncGenerator<Uint8Array> {
  if (!Array.isArray(options?.schema)) {
    throw new TypeError("Supply a Parquet schema to stream rows");
  }
  const { schema, ...encoding } = options;
  for await (const chunk of writeParquetStream(
    schema,
    rows(frame, options),
    encoding,
  )) {
    encoding.signal?.throwIfAborted();
    yield chunk;
    // A cancelled upload must close the input before the encoder pulls more rows.
    encoding.signal?.throwIfAborted();
  }
}
