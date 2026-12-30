import {
  context,
  lookupKey,
  integer,
  namesOf,
  project,
  requireColumns,
  unique,
  type Context,
  type LookupKey,
  type Row,
} from "./core.js";
import { Batch, createAccumulator, type Expr, refs } from "./expr.js";

export interface Plan {
  label: string;
  names?: string[];
  /** Views share buffers, typed plans rebuild rows, partial plans infer computed fields. */
  arrow?: "view" | "typed" | "partial";
  parents: Plan[];
  top?: (n: number) => Plan | undefined;
  // Only row-preserving operators may forward a requested prefix.
  run: (ctx: Context, maxRows?: number) => AsyncIterable<Batch>;
}
export type Source = (ctx: Context) => Iterable<Row> | AsyncIterable<Row>;
export function explain(plan: Plan, depth = 0): string {
  return [
    "  ".repeat(depth) + plan.label,
    ...plan.parents.map((p) => explain(p, depth + 1)),
  ].join("\n");
}
export async function* batches(
  rows: Iterable<Row> | AsyncIterable<Row>,
  ctx: Context,
  columns?: readonly string[],
  maxRows = Infinity,
  fields?: Batch["arrowSchema"],
): AsyncGenerator<Batch> {
  let names = columns && unique(columns),
    buffer: Row[] = [],
    sent = false;
  for await (const row of rows) {
    ctx.signal?.throwIfAborted();
    if (!row || typeof row !== "object" || Array.isArray(row)) {
      throw new TypeError("Expected row objects");
    }
    names ??= unique(namesOf([row]));
    if (!columns) {
      for (const name of Object.keys(row)) {
        if (!names.includes(name)) {
          throw new Error(
            `Unexpected field "${name}". Supply columns for streams with optional fields.`,
          );
        }
      }
    }
    buffer.push(project(row, names));
    if (--maxRows === 0) {
      break;
    }
    if (buffer.length === ctx.batchSize) {
      yield new Batch(names, buffer, ctx, fields);
      sent = true;
      buffer = [];
    }
  }
  if (!sent || buffer.length) {
    yield new Batch(names ?? [], buffer, ctx, fields);
  }
}
export function scan(
  label: string,
  source: Source,
  names?: readonly string[],
): Plan {
  return {
    label,
    names: names && unique(names),
    parents: [],
    run: (ctx, maxRows) => batches(source(ctx), ctx, names, maxRows),
  };
}
export async function materialize(
  plan: Plan,
  ctx: Context = context(),
): Promise<Batch> {
  const rows: Row[] = [];
  let names: string[] = plan.names ?? [];
  let fields: Batch["arrowSchema"];
  for await (const batch of plan.run(ctx)) {
    fields = batch.arrowSchema;
    ctx.signal?.throwIfAborted();
    names = batch.names;
    for (const row of batch.rows) {
      rows.push(row);
    }
  }
  ctx.signal?.throwIfAborted();
  return new Batch(names, rows, ctx, fields);
}

export async function materializeColumns(plan: Plan, ctx: Context) {
  const columns = new Map<string, unknown[]>();
  let names = plan.names ?? [];
  for await (const batch of plan.run(ctx)) {
    ctx.signal?.throwIfAborted();
    names = batch.names;
    for (const name of names) {
      columns.set(name, batch.column(name, columns.get(name)));
    }
  }
  ctx.signal?.throwIfAborted();
  return Object.fromEntries(
    names.map((name) => [name, columns.get(name) ?? []]),
  );
}

export async function schemaNames(plan: Plan, ctx: Context): Promise<string[]> {
  return (
    plan.names ??
    (await emptyBatch(plan, { ...ctx, projection: undefined })).names
  );
}

export async function emptyBatch(plan: Plan, ctx: Context): Promise<Batch> {
  if (plan.arrow || !plan.names) {
    const input = {
      ...ctx,
      projection: plan.arrow ? ctx.projection : undefined,
      schemaOnly: true,
      batchSize: 1,
    };
    for await (const batch of plan.run(input, 1)) {
      return new Batch(batch.names, [], ctx, batch.arrowSchema);
    }
  }
  return new Batch(plan.names ?? [], [], ctx);
}

export function* split(b: Batch, ctx: Context) {
  if (b.length <= ctx.batchSize) {
    yield b;
    return;
  }
  for (let i = 0; i < b.length; i += ctx.batchSize) {
    yield b.slice(i, Math.min(ctx.batchSize, b.length - i), ctx);
  }
}
function materializedArrow(plan: Plan) {
  return plan.arrow === "view" ? "typed" : plan.arrow;
}

export function transform(
  parent: Plan,
  label: string,
  fn: (b: Batch, ctx: Context) => Promise<Batch>,
  options: { global?: boolean; uses?: string[]; preservesNames?: boolean } = {},
): Plan {
  return {
    label,
    names: options.preservesNames ? parent.names : undefined,
    arrow: options.preservesNames ? materializedArrow(parent) : undefined,
    parents: [parent],
    async *run(ctx) {
      if (ctx.schemaOnly && options.preservesNames) {
        yield await emptyBatch(parent, ctx);
        return;
      }
      const projection =
        ctx.projection && options.uses
          ? [...new Set([...ctx.projection, ...options.uses])]
          : undefined;
      const input = { ...ctx, projection };
      if (options.global) {
        yield* split(await fn(await materialize(parent, input), ctx), ctx);
        return;
      }
      for await (const b of parent.run(input)) {
        ctx.signal?.throwIfAborted();
        yield* split(await fn(b, ctx), ctx);
      }
    },
  };
}
export function resolveColumns(
  parent: Plan,
  label: string,
  build: (input: Plan, names: string[]) => Plan,
  options: {
    forwardLimit?: boolean;
    sharedLimit?: boolean;
    preservesArrow?: boolean;
  } = {},
): Plan {
  if (parent.names) {
    return build(parent, parent.names);
  }
  return {
    label,
    parents: [parent],
    arrow: options.preservesArrow ? parent.arrow : undefined,
    async *run(ctx, maxRows) {
      // Discover the schema in the same pass even when the source is a one-shot stream.
      const prefix = options.forwardLimit ? maxRows : undefined;
      const bounded =
        prefix && Number.isSafeInteger(prefix)
          ? parent.top?.(prefix)
          : undefined;
      // An appended source reveals its fields before we know how many rows
      // the preceding source contributes. Probe just one row for a finite page.
      const batchSize =
        options.sharedLimit && Number.isFinite(prefix) ? 1 : ctx.batchSize;
      const input = (bounded ?? parent)
        .run({ ...ctx, projection: undefined, batchSize }, prefix)
        [Symbol.asyncIterator]();
      try {
        const first = await input.next();
        // An empty file listing may emit no batches. It still participates
        // in schema alignment, including by-name unions with populated data.
        const batch = first.done ? new Batch([], [], ctx) : first.value;
        const replay: Plan = {
          label: "Input",
          names: batch.names,
          arrow: parent.arrow,
          parents: [],
          async *run() {
            yield batch;
            if (first.done) {
              return;
            }
            while (true) {
              const next = await input.next();
              if (next.done) {
                return;
              }
              yield next.value;
            }
          },
        };
        const resolved = build(replay, batch.names);
        if (ctx.schemaOnly && resolved.names && !resolved.arrow) {
          yield new Batch(resolved.names, [], ctx);
          return;
        }
        yield* resolved.run(ctx, maxRows);
      } finally {
        await input.return?.();
      }
    },
  };
}
export function selectPlan(
  plan: Plan,
  expressions: Expr[],
  mode: "select" | "extend" | "columns" = "select",
): Plan {
  const extend = mode === "extend";
  unique(expressions.map((e) => e.name));
  const aggregate = expressions.some((e) => e.scope === "aggregate");
  if (
    aggregate &&
    !extend &&
    expressions.some((e) => e.scope === "row" || e.scope === "window")
  ) {
    throw new Error("Use over() to project aggregates alongside rows");
  }
  if (aggregate && !extend && expressions.every((e) => e.reducer)) {
    return aggregatePlan(plan, [], expressions);
  }
  const wildcard = (e: Expr) =>
    mode === "select" && e.name === "*" && e.refs.includes("*");
  const projectAll = expressions.some(wildcard);
  const outputs = expressions.map((e) => e.name);
  const resolve = (input: string[]) =>
    extend
      ? [...new Set([...input, ...outputs])]
      : unique(expressions.flatMap((e) => (wildcard(e) ? input : [e.name])));
  const passthrough = extend || projectAll;
  const known = plan.names ? resolve(plan.names) : undefined;
  const operation = aggregate ? "Aggregate" : "Select";
  const label = `${extend ? "WithColumns" : operation} [${outputs.join(", ")}]`;
  const rowOnly = !aggregate && expressions.every((e) => e.scope !== "window");
  return {
    label,
    parents: [plan],
    names: known ?? (passthrough ? undefined : outputs),
    arrow:
      plan.arrow &&
      expressions.some((e) => !wildcard(e) && e.sourceColumn === undefined)
        ? "partial"
        : plan.arrow,
    top:
      plan.top && rowOnly
        ? (n) => {
            const bounded = plan.top!(n);
            return bounded && selectPlan(bounded, expressions, mode);
          }
        : undefined,
    async *run(ctx, maxRows) {
      // Avoid computing unused expressions, especially media decodes and remote calls.
      const items = expressions.filter(
        (e) =>
          !wildcard(e) && (!ctx.projection || ctx.projection.includes(e.name)),
      );
      const required = refs(items);
      if (passthrough && ctx.projection) {
        for (const n of ctx.projection) {
          if (!outputs.includes(n) && !required.includes(n)) {
            required.push(n);
          }
        }
      }
      const projection = passthrough && !ctx.projection ? undefined : required;
      const scalar = aggregate && !extend;
      if (scalar && items.every((e) => e.reducer)) {
        yield* aggregatePlan(plan, [], items).run(ctx);
        return;
      }
      const global =
        scalar ||
        items.some((e) => e.scope === "aggregate" || e.scope === "window");
      const input = { ...ctx, projection };
      const evaluate = async (b: Batch) => {
        const all = resolve(b.names);
        const names = ctx.projection ?? all;
        requireColumns(all, names);
        const arrow = b.arrowProjection(names, items);
        if (ctx.schemaOnly) {
          return new Batch(names, [], ctx, arrow?.schema);
        }
        if (arrow?.record) {
          return new Batch(names, arrow.record, ctx);
        }
        const values = await Promise.all(
          items.map((e) => (scalar ? b.eval(e) : b.vector(e))),
        );
        const computed = new Map(items.map((e, j) => [e.name, values[j]]));
        const columns = names.map(
          (name) => computed.get(name) ?? b.column(name),
        );
        return new Batch(
          names,
          { columns, start: 0, length: scalar ? 1 : b.length },
          ctx,
          arrow?.schema,
        );
      };
      if (global && !ctx.schemaOnly) {
        yield* split(await evaluate(await materialize(plan, input)), ctx);
      } else {
        for await (const b of plan.run(input, maxRows)) {
          yield await evaluate(b);
        }
      }
    },
  };
}
export function slicePlan(plan: Plan, offset: number, limit?: number): Plan {
  integer(offset, "offset");
  if (limit != null) {
    integer(limit, "limit");
  }
  if (plan.top && limit && offset === 0) {
    const bounded = plan.top(limit);
    if (bounded) {
      return bounded;
    }
  }
  return {
    label: limit == null ? `Offset ${offset}` : `Limit ${limit}`,
    parents: [plan],
    // Pass the page boundary through offsets to a bounded sort when possible.
    top:
      limit == null && plan.top
        ? (n) => {
            if (!Number.isSafeInteger(offset + n)) {
              return;
            }
            const bounded = plan.top!(offset + n);
            return bounded && slicePlan(bounded, offset);
          }
        : undefined,
    names: plan.names,
    arrow: plan.arrow,
    async *run(ctx, maxRows) {
      if (limit === 0 || ctx.schemaOnly) {
        yield await emptyBatch(plan, ctx);
        return;
      }
      let skip = offset,
        remaining = Math.min(limit ?? Infinity, maxRows ?? Infinity),
        sent = false,
        names: string[] = [],
        fields: Batch["arrowSchema"];
      const input = {
        ...ctx,
        batchSize: Math.max(1, Math.min(ctx.batchSize, skip + remaining)),
      };
      for await (const b of plan.run(input, skip + remaining)) {
        names = b.names;
        fields = b.arrowSchema;
        const start = Math.min(skip, b.length);
        skip -= start;
        const length = Math.min(b.length - start, remaining);
        if (length) {
          remaining -= length;
          yield b.slice(start, length, ctx);
          sent = true;
        }
        if (!remaining) {
          break;
        }
      }
      if (!sent) {
        yield new Batch(names, [], ctx, fields);
      }
    },
  };
}
export function cachePlan(parent: Plan): Plan {
  let snapshot: Promise<Batch> | undefined;
  return {
    label: "Cache",
    arrow: materializedArrow(parent),
    parents: [parent],
    names: parent.names,
    async *run(ctx) {
      if (ctx.schemaOnly && !snapshot) {
        yield* parent.run(ctx);
        return;
      }
      snapshot ??= materialize(parent, { ...ctx, projection: undefined }).catch(
        (e) => {
          snapshot = undefined;
          throw e;
        },
      );
      const batch = await snapshot;
      yield* batches(batch.rows, ctx, batch.names, Infinity, batch.arrowSchema);
    },
  };
}

export function aggregatePlan(
  parent: Plan,
  keys: Expr[],
  aggs: Expr[],
  normalizeKey?: (value: unknown) => unknown,
): Plan {
  const names = unique([...keys, ...aggs].map((e) => e.name));
  const label =
    (keys.length
      ? "GroupBy [" + keys.map((e) => e.name).join(", ") + "] "
      : "") +
    "Aggregate [" +
    aggs.map((a) => a.name).join(", ") +
    "]";
  return {
    label,
    names,
    parents: [parent],
    async *run(ctx) {
      const selected = ctx.projection
        ? aggs.filter((e) => ctx.projection!.includes(e.name))
        : aggs;
      const outputs = [...keys, ...selected].map((e) => e.name);
      const reducers = selected.map((e) => e.reducer!);
      const inputs = reducers.map((r) => r.input);
      function start(values: unknown[]) {
        return { values, states: reducers.map(createAccumulator) };
      }
      const groups = new Map<LookupKey, ReturnType<typeof start>>();
      const global = keys.length ? undefined : start([]);
      if (global) {
        groups.set("", global);
      }
      for await (const batch of parent.run({
        ...ctx,
        projection: refs([...keys, ...inputs]),
      })) {
        const keyVectors = await batch.vectors(keys);
        const data = await batch.vectors(inputs);
        for (let i = 0; i < batch.length; i++) {
          let group = global;
          if (!group) {
            // A single key needs a tuple only when its group is created.
            const values =
              keys.length > 1 ? keyVectors.map((v) => v[i]) : undefined;
            // Normalize only the lookup. The first row supplies the output keys.
            const groupKey = normalizeKey
              ? lookupKey(
                  values
                    ? values.map(normalizeKey)
                    : normalizeKey(keyVectors[0][i]),
                )
              : lookupKey(values ?? keyVectors[0][i]);
            group = groups.get(groupKey);
            if (!group) {
              group = start(values ?? [keyVectors[0][i]]);
              groups.set(groupKey, group);
            }
          }
          for (let j = 0; j < group.states.length; j++) {
            group.states[j].add(data[j][i]);
          }
        }
      }
      function* rows() {
        for (const { values, states } of groups.values()) {
          const result = [...values, ...states.map((s) => s.finish())];
          yield Object.fromEntries(outputs.map((name, i) => [name, result[i]]));
        }
      }
      yield* batches(rows(), ctx, outputs);
    },
  };
}
