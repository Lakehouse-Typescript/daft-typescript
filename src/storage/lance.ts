import type { LanceDataset as Dataset } from "lance-typescript";
import {
  context,
  integer,
  requireColumns,
  unique,
  type Row,
  type ExecutionOptions,
} from "../core.js";
import { Batch } from "../expr.js";
import { DataFrame } from "../frame.js";
import { batches } from "../plan.js";
import { arrowBatch, checkArrowOptions, type ArrowOptions } from "./arrow.js";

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
    ) {
      throw new TypeError(
        "Lance resume keys must be strings, bigints or safe integers",
      );
    }
    if (!pending.has(id)) {
      pending.set(id, row);
    }
  }
  if (dataset) {
    const field = dataset.schema.find((f) => f.parentId < 0 && f.name === key);
    if (!field) {
      throw new Error("Missing Lance resume column " + key);
    }
    for await (const ids of dataset.scanBatches([field.id], {
      predicate: {
        fieldId: field.id,
        operator: "in",
        values: [...pending.keys()],
      },
      signal: batch.ctx.signal,
      batchSize: batch.ctx.batchSize,
    })) {
      for (const row of ids) {
        pending.delete(row[key] as ResumeKey);
      }
      if (!pending.size) {
        break;
      }
    }
  }
  return new Batch(batch.names, [...pending.values()], batch.ctx);
}

function writeMode(options: WriteLanceOptions) {
  const mode = options.mode ?? "create";
  if (!["create", "append", "resume"].includes(mode)) {
    throw new TypeError("Expected Lance mode create, append or resume");
  }
  if (
    mode === "resume"
      ? typeof options.key !== "string" || !options.key
      : options.key !== undefined
  ) {
    throw new TypeError("Specify a key column for Lance resume mode only");
  }
  checkArrowOptions(options);
  return mode;
}

export async function writeLance(
  frame: DataFrame,
  path: string,
  options: WriteLanceOptions = {},
) {
  const ctx = context(options);
  const mode = writeMode(options);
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
      ) {
        throw error;
      }
    }
  }
  let schema = options.schema;
  let names = frame.plan.names ?? [];
  for await (const input of frame.plan.run(ctx)) {
    ctx.signal?.throwIfAborted();
    names = input.names;
    for (let i = 0; i < input.rows.length; i += ctx.batchSize) {
      let batch = new Batch(names, input.rows.slice(i, i + ctx.batchSize), ctx);
      if (options.mode === "resume") {
        batch = await unseenRows(batch, options.key, dataset);
      }
      if (!batch.rows.length) {
        continue;
      }
      const table = arrowBatch(batch, options, schema);
      schema ??= table.schema;
      if (options.mode === "resume") {
        const key = options.key;
        const ids = table.getChild(key);
        if (!ids || batch.rows.some((row, i) => ids.get(i) !== row[key])) {
          throw new TypeError(
            "The Arrow schema must preserve Lance resume keys exactly",
          );
        }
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
  if (dataset) {
    return dataset;
  }
  if (options.mode === "resume") {
    requireColumns(names, [options.key]);
  }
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
    async *run(ctx, maxRows) {
      const { LanceDataset } = await import("lance-typescript");
      const { NodeLanceStorage } = await import("lance-typescript/node");
      const dataset = await LanceDataset.open(new NodeLanceStorage(path));
      const fields = dataset.schema.filter((f) => f.parentId < 0);
      const all = fields.map((f) => f.name);
      if (options.columns) {
        requireColumns(all, options.columns);
      }
      const available = options.columns ?? all;
      const projected = ctx.projection?.length ? ctx.projection : available;
      const names = unique(options.nearest ? available : projected);
      requireColumns(available, names);
      ctx.signal?.throwIfAborted();
      if (ctx.schemaOnly) {
        if (options.nearest) {
          requireColumns(all, [options.nearest.column]);
          integer(options.nearest.k, "k", 1);
        }
        yield new Batch(
          options.nearest ? unique([...names, "_distance"]) : names,
          [],
          ctx,
        );
        return;
      }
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
        })) {
          yield* batch;
        }
      }
      yield* batches(rows(), ctx, names, maxRows);
    },
  });
}
