import {
  RecordBatch,
  Vector,
  schema as arrowSchema,
  schemaEquals,
  type Schema,
  type Table,
} from "arrow-typescript";
import { unique, requireColumns, type Context } from "../core.js";
import { Batch } from "../expr.js";
import { DataFrame } from "../frame.js";

type Records = Iterable<RecordBatch> | AsyncIterable<RecordBatch>;

/** Each action opens a fresh sequence. Yield a zero-row record for a typed empty source. */
export type ArrowBatchSource = (options: {
  signal?: AbortSignal;
  batchSize: number;
}) => Records;

function projectSchema(schema: Schema, names?: string[]) {
  const available = unique(schema.fields.map((f) => f.name));
  if (!names) {
    return schema;
  }
  requireColumns(available, names);
  return arrowSchema(
    names.map((name) => schema.fields[available.indexOf(name)]),
    schema.metadata,
  );
}

// A fixed-size page can straddle two IPC records. Concatenate just those
// fragments, keeping whole batches and single-record slices as Arrow views.
function join(parts: RecordBatch[], length: number) {
  if (parts.length === 1) {
    return parts[0];
  }
  const schema = parts[0].schema;
  return new RecordBatch(
    schema,
    schema.fields.map(({ type }, i) =>
      Vector.concat(
        type,
        parts.map((p) => p.columns[i]),
      ),
    ),
    length,
  );
}

export async function* arrowBatches(
  records: Records,
  ctx: Context,
  remaining: number,
  schema?: Schema,
  fill = !ctx.keepArrowBatches,
) {
  let selected = schema && projectSchema(schema, ctx.projection);
  let names = selected?.fields.map((f) => f.name);
  if (ctx.schemaOnly && names) {
    yield new Batch(names, [], ctx, selected);
    return;
  }
  const batchSize = ctx.keepArrowBatches ? Infinity : ctx.batchSize;
  let parts: RecordBatch[] = [];
  let pending = 0,
    sent = false;
  for await (const record of records) {
    ctx.signal?.throwIfAborted();
    if (!schema) {
      schema = record.schema;
      selected = projectSchema(schema, ctx.projection);
      names = selected.fields.map((f) => f.name);
    } else if (!schemaEquals(schema, record.schema)) {
      throw new TypeError("Arrow record batch schema changed during the scan");
    }
    if (ctx.schemaOnly) {
      yield new Batch(names!, [], ctx, selected);
      return;
    }
    const input = ctx.projection ? record.select(ctx.projection) : record;
    let start = 0;
    while (start < input.numRows) {
      const size = Math.min(
        input.numRows - start,
        batchSize - pending,
        remaining,
      );
      const end = start + size;
      parts.push(
        !start && size === input.numRows ? input : input.slice(start, end),
      );
      pending += size;
      remaining -= size;
      start = end;
      if (pending === batchSize || !remaining || !fill) {
        yield new Batch(names!, join(parts, pending), ctx);
        ctx.signal?.throwIfAborted();
        if (!remaining) {
          return;
        }
        sent = true;
        parts = [];
        pending = 0;
      }
    }
  }
  ctx.signal?.throwIfAborted();
  if (!names) {
    throw new TypeError(
      "An empty Arrow source must yield a zero-row record batch with its schema",
    );
  }
  if (pending) {
    yield new Batch(names, join(parts, pending), ctx);
  } else if (!sent) {
    yield new Batch(names, [], ctx, selected);
  }
}

/** Borrow immutable Arrow buffers. A factory is pulled only as the scan needs records. */
export function fromArrow(input: Table | RecordBatch | ArrowBatchSource) {
  const known = typeof input !== "function" ? input.schema : undefined;
  return new DataFrame({
    label: "Arrow scan",
    names: known && unique(known.fields.map((f) => f.name)),
    arrow: "view",
    parents: [],
    async *run(ctx, maxRows = Infinity) {
      ctx.signal?.throwIfAborted();
      if (typeof input === "function") {
        const records = input({ signal: ctx.signal, batchSize: ctx.batchSize });
        yield* arrowBatches(records, ctx, maxRows, undefined, false);
      } else {
        const records = "batches" in input ? input.batches : [input];
        yield* arrowBatches(records, ctx, maxRows, input.schema);
      }
    },
  });
}
