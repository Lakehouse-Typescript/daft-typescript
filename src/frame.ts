import {
  asColumns,
  bool,
  context,
  field,
  integer,
  key,
  namesOf,
  project,
  requireColumns,
  rowsFromColumns,
  unique,
  type Columns,
  type ExecutionOptions,
  type Field,
  type MaybePromise,
  type Row,
  type SortOptions,
} from "./core.js";
import {
  Batch,
  Expr,
  asExpr,
  col,
  countRows,
  exprs,
  lit,
  type Column,
  type Selection,
} from "./expr.js";
import {
  aggregatePlan,
  batches,
  cachePlan,
  explain,
  materialize,
  scan,
  selectPlan,
  slicePlan,
  transform,
  type Plan,
  type Source,
} from "./plan.js";
import { sortPlan } from "./sort.js";
import {
  queryResultPlan,
  queryStreamPlan,
  type QueryOpener,
  type QueryResult,
} from "./query.js";
import {
  asOfPlan,
  type AsOfOptions,
  explodePlan,
  groupPlan,
  joinPlan,
  pivotPlan,
  samplePlan,
  setPlan,
  type ExplodeOptions,
  type JoinOptions,
} from "./relational.js";
import {
  toArrow,
  writeCsv,
  writeJson,
  writeLance,
  writeParquet,
  type WriteCsvOptions,
  type WriteJsonOptions,
  type WriteLanceOptions,
  type WriteParquetOptions,
  type ArrowOptions,
} from "./storage.js";
import { reduce, type Reduction } from "./aggregate.js";
import type { Table, RecordBatch } from "arrow-typescript";

function expressions(items: readonly Selection[]) {
  const list = exprs(items);
  if (!list.length) throw new Error("Expected at least one expression");
  return list;
}
function list<T>(items: T | readonly T[]): readonly T[] {
  return Array.isArray(items) ? items : [items as T];
}
export type ColumnMap = Record<string, unknown>;
export type BatchMapper = (
  rows: Row[],
  signal?: AbortSignal,
) => MaybePromise<readonly Row[]>;
export interface MapOptions {
  columns?: string[];
  batchSize?: number;
  concurrency?: number;
}

type Normalize<V> = undefined extends V ? Exclude<V, undefined> | null : V;
type RowOf<T extends object> = {
  [K in keyof T as K extends string ? K : never]-?: Normalize<T[K]>;
};
type QueryRecord<R extends object> = [R] extends [readonly unknown[]]
  ? Row
  : RowOf<R>;
type Cells<T extends Columns> = { [K in keyof T]: Normalize<T[K][number]> };
type Added<F extends ColumnMap> = {
  [K in keyof F]: F[K] extends Expr<infer V> ? V | null : Normalize<F[K]>;
};
type Updated<T extends Row, F extends ColumnMap> = Omit<T, keyof F> & Added<F>;
export class DataFrame<T extends Row = Row> implements AsyncIterable<T> {
  constructor(readonly plan: Plan) {}
  static fromRows<R extends object>(rows: readonly R[]) {
    return fromRows(rows);
  }
  static fromQueryResult<Q extends QueryResult>(result: Q) {
    return new DataFrame<QueryRecord<Q["rows"][number]>>(
      queryResultPlan(result),
    );
  }
  static fromColumns<C extends Columns>(columns: C) {
    return fromColumns(columns);
  }
  col<K extends keyof T & string>(name: K): Expr<NonNullable<T[K]>>;
  col<V = unknown>(name: string): Expr<V>;
  col(name: string) {
    return col(name);
  }
  select<K extends keyof T & string>(...items: K[]): DataFrame<Pick<T, K>>;
  select<K extends keyof T & string>(
    items: readonly K[],
  ): DataFrame<Pick<T, K>>;
  select(...items: Selection[]): DataFrame;
  select(...items: Selection[]): DataFrame {
    return new DataFrame(selectPlan(this.plan, expressions(items)));
  }
  withColumn<K extends string, V>(name: K, value: V) {
    return this.withColumns({ [name]: value } as Record<K, V>);
  }
  withColumns<F extends ColumnMap>(fields: F): DataFrame<Updated<T, F>> {
    const items = Object.entries(fields).map(([n, v]) =>
      (v instanceof Expr ? v : lit(v)).alias(n),
    );
    return new DataFrame<Updated<T, F>>(selectPlan(this.plan, items, true));
  }
  rename(mapping: Record<string, string>) {
    return new DataFrame(
      transform(this.plan, "Rename", async (b, ctx) => {
        requireColumns(b.names, Object.keys(mapping));
        const names = unique(
          b.names.map((n) => (Object.hasOwn(mapping, n) ? mapping[n] : n)),
        );
        return new Batch(
          names,
          b.rows.map((r) =>
            Object.fromEntries(b.names.map((n, i) => [names[i], r[n]])),
          ),
          ctx,
        );
      }),
    );
  }
  withColumnRenamed(before: string, after: string) {
    return this.rename({ [before]: after });
  }
  exclude(...items: (string | readonly string[])[]) {
    const remove = items.flat();
    return new DataFrame(
      transform(this.plan, `Exclude [${remove.join(", ")}]`, async (b, ctx) => {
        requireColumns(b.names, remove);
        const names = b.names.filter((n) => !remove.includes(n));
        return new Batch(
          names,
          b.rows.map((r) => project(r, names)),
          ctx,
        );
      }),
    );
  }
  drop(...items: string[]) {
    return this.exclude(...items);
  }
  filter(predicate: Expr) {
    if (predicate.scope === "aggregate")
      throw new Error("Expected a row predicate");
    return new DataFrame<T>(
      transform(
        this.plan,
        `Filter [${predicate.refs.join(", ")}]`,
        async (b, ctx) => {
          const mask = await b.vector(predicate);
          return new Batch(
            b.names,
            b.rows.filter((_, i) => bool(mask[i]) === true),
            ctx,
          );
        },
        {
          global: predicate.scope === "window",
          uses: predicate.refs,
          preservesNames: true,
        },
      ),
    );
  }
  where(predicate: Expr) {
    return this.filter(predicate);
  }
  private dropMissing(
    test: (v: unknown) => boolean,
    names: string[],
    label: string,
  ) {
    return new DataFrame<T>(
      transform(this.plan, label, async (b, ctx) => {
        requireColumns(b.names, names);
        const columns = names.length ? names : b.names;
        return new Batch(
          b.names,
          b.rows.filter((row) => !columns.some((n) => test(row[n]))),
          ctx,
        );
      }),
    );
  }
  dropNull(...names: string[]) {
    return this.dropMissing((v) => v == null, names, "DropNull");
  }
  dropNaN(...names: string[]) {
    return this.dropMissing(Number.isNaN, names, "DropNaN");
  }
  limit(n: number) {
    return new DataFrame<T>(slicePlan(this.plan, 0, n));
  }
  offset(n: number) {
    return new DataFrame<T>(slicePlan(this.plan, n));
  }
  sort(by: Selection, options: SortOptions | boolean = {}) {
    return new DataFrame<T>(
      sortPlan(
        this.plan,
        expressions([by]),
        typeof options === "boolean" ? { desc: options } : options,
      ),
    );
  }
  distinct(...on: Selection[]) {
    const keys = exprs(on),
      parent = this.plan;
    return new DataFrame<T>({
      label: "Distinct",
      parents: [parent],
      names: parent.names,
      async *run(ctx) {
        const seen = new Set<string>();
        for await (const b of parent.run({ ...ctx, projection: undefined })) {
          const vectors = await b.vectors(keys);
          yield new Batch(
            b.names,
            b.rows.filter((row, i) => {
              const k = key(keys.length ? vectors.map((v) => v[i]) : row);
              if (seen.has(k)) return false;
              seen.add(k);
              return true;
            }),
            ctx,
          );
        }
      },
    });
  }
  dropDuplicates(...on: Selection[]) {
    return this.distinct(...on);
  }
  sample(fraction: number, seed = Math.floor(Math.random() * 2 ** 32)) {
    return new DataFrame<T>(samplePlan(this.plan, fraction, seed));
  }
  join(other: DataFrame, on: JoinOptions | Selection) {
    const options =
      typeof on === "string" || on instanceof Expr || Array.isArray(on)
        ? { on }
        : (on as JoinOptions);
    return new DataFrame(joinPlan(this.plan, other.plan, options));
  }
  joinAsof(other: DataFrame, options: AsOfOptions) {
    return new DataFrame(asOfPlan(this.plan, other.plan, options));
  }
  crossJoin(other: DataFrame) {
    return this.join(other, { how: "cross" });
  }
  concat(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "concat"));
  }
  union(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "union"));
  }
  unionAll(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "unionAll"));
  }
  unionByName(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "union", true));
  }
  unionAllByName(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "unionAll", true));
  }
  intersect(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "intersect"));
  }
  intersectAll(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "intersectAll"));
  }
  exceptDistinct(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "except"));
  }
  exceptAll(other: DataFrame) {
    return new DataFrame(setPlan(this.plan, other.plan, "exceptAll"));
  }
  groupBy(...keys: Selection[]) {
    return new GroupedDataFrame(this, expressions(keys));
  }
  groupby(...keys: Selection[]) {
    return this.groupBy(...keys);
  }
  agg(...items: (Expr | readonly Expr[])[]) {
    const aggs = items.flat();
    if (!aggs.length || aggs.some((e) => e.scope !== "aggregate"))
      throw new Error("Expected aggregate expressions");
    return this.select(aggs);
  }
  private reduceColumns(op: Reduction, items: Selection[]) {
    return columnReduction(this.plan, [], op, items);
  }
  sum(...items: Selection[]) {
    return this.reduceColumns("sum", items);
  }
  mean(...items: Selection[]) {
    return this.reduceColumns("mean", items);
  }
  min(...items: Selection[]) {
    return this.reduceColumns("min", items);
  }
  max(...items: Selection[]) {
    return this.reduceColumns("max", items);
  }
  count(...items: Selection[]) {
    return this.agg(
      items.length ? exprs(items).map((e) => e.count()) : [countRows()],
    );
  }
  explode(columns: string | readonly string[], options: ExplodeOptions = {}) {
    return new DataFrame(explodePlan(this.plan, [...list(columns)], options));
  }
  unpivot(
    ids: string | readonly string[],
    values: string | readonly string[] = [],
    variableName = "variable",
    valueName = "value",
  ) {
    const keep = list(ids),
      melt = list(values);
    return new DataFrame(
      transform(this.plan, "Unpivot", async (b, ctx) => {
        requireColumns(b.names, [...keep, ...melt]);
        const cols = melt.length
          ? melt
          : b.names.filter((n) => !keep.includes(n));
        const names = unique([...keep, variableName, valueName]);
        return new Batch(
          names,
          b.rows.flatMap((r) =>
            cols.map((n) => ({
              ...project(r, keep),
              [variableName]: n,
              [valueName]: r[n],
            })),
          ),
          ctx,
        );
      }),
    );
  }
  pivot(
    groupBy: Selection,
    column: string,
    value: string,
    op: Reduction = "sum",
    names?: string[],
  ) {
    return new DataFrame(
      pivotPlan(this.plan, expressions([groupBy]), column, value, op, names),
    );
  }
  mapBatches(fn: BatchMapper, options: MapOptions = {}) {
    const parent = this.plan;
    const concurrency = integer(options.concurrency ?? 1, "concurrency", 1);
    return new DataFrame({
      label: "MapBatches",
      parents: [parent],
      names: options.columns,
      async *run(ctx) {
        const input = {
          ...ctx,
          batchSize: integer(
            options.batchSize ?? ctx.batchSize,
            "batchSize",
            1,
          ),
          projection: undefined,
        };
        let names = options.columns && unique(options.columns),
          sent = false;
        const queue: Promise<readonly Row[]>[] = [];
        async function* flush() {
          const rows = await queue.shift()!;
          if (!Array.isArray(rows))
            throw new Error("Batch mapper must return an array of rows");
          if (!rows.length) return;
          names ??= unique(namesOf(rows));
          if (!options.columns) requireColumns(names, namesOf(rows));
          sent = true;
          yield* batches(rows, ctx, names);
        }
        try {
          for await (const b of parent.run(input)) {
            if (!b.rows.length) continue;
            const pending = Promise.resolve(fn(b.rows, ctx.signal));
            pending.catch(() => {});
            queue.push(pending);
            if (queue.length >= concurrency) yield* flush();
          }
          while (queue.length) yield* flush();
          if (!sent) yield new Batch(names ?? [], [], ctx);
        } finally {
          await Promise.allSettled(queue);
        }
      },
    });
  }
  pipe<R>(fn: (frame: DataFrame) => R): R {
    return fn(this);
  }
  cache() {
    return new DataFrame<T>(cachePlan(this.plan));
  }
  explain() {
    return explain(this.plan);
  }
  async *iterRows(options: ExecutionOptions = {}): AsyncGenerator<T> {
    for await (const rows of this.intoBatches(options)) {
      for (const row of rows) {
        options.signal?.throwIfAborted();
        yield row;
      }
    }
  }
  [Symbol.asyncIterator]() {
    return this.iterRows();
  }
  async *intoBatches(options: ExecutionOptions = {}): AsyncGenerator<T[]> {
    const ctx = context(options);
    for await (const b of this.plan.run(ctx)) {
      for (let i = 0; i < b.rows.length; i += ctx.batchSize) {
        ctx.signal?.throwIfAborted();
        yield b.rows.slice(i, i + ctx.batchSize) as T[];
      }
    }
  }
  async collect(options: ExecutionOptions = {}): Promise<T[]> {
    return (await materialize(this.plan, context(options))).rows as T[];
  }
  toArray(options?: ExecutionOptions) {
    return this.collect(options);
  }
  toPyList(options?: ExecutionOptions) {
    return this.collect(options);
  }
  async toColumns(options?: ExecutionOptions) {
    const b = await materialize(this.plan, context(options));
    return asColumns(b.names, b.rows) as { [K in keyof T]: T[K][] };
  }
  toPyDict(options?: ExecutionOptions) {
    return this.toColumns(options);
  }
  async columnNames() {
    const b = await materialize(this.limit(0).plan);
    return [...b.names];
  }
  async schema(): Promise<Field[]> {
    const b = await materialize(this.plan);
    return b.names.map((n) =>
      field(
        n,
        b.rows.map((r) => r[n]),
      ),
    );
  }
  describe() {
    return new DataFrame(
      transform(
        this.plan,
        "Describe",
        async (b, ctx) => {
          const rows = b.names.map((n) => ({
            column_name: n,
            type: field(
              n,
              b.rows.map((r) => r[n]),
            ).type,
          }));
          return new Batch(["column_name", "type"], rows, ctx);
        },
        { global: true },
      ),
    );
  }
  summarize() {
    return new DataFrame(
      transform(
        this.plan,
        "Summarize",
        async (b, ctx) => {
          const rows = b.names.map((n) => {
            const values = b.rows.map((row) => row[n]),
              type = field(n, values).type;
            const scalar = [
              "bool",
              "int",
              "float",
              "bigint",
              "string",
              "timestamp",
            ].includes(type);
            const count = values.filter((x) => x != null).length;
            return {
              column: n,
              type,
              min: scalar ? reduce(values, "min") : null,
              max: scalar ? reduce(values, "max") : null,
              count,
              count_nulls: values.length - count,
              count_distinct: scalar ? reduce(values, "countDistinct") : null,
            };
          });
          return new Batch(
            [
              "column",
              "type",
              "min",
              "max",
              "count",
              "count_nulls",
              "count_distinct",
            ],
            rows,
            ctx,
          );
        },
        { global: true },
      ),
    );
  }
  async countRows(options?: ExecutionOptions) {
    let n = 0;
    for await (const batch of this.intoBatches(options)) n += batch.length;
    return n;
  }
  async head(n = 8) {
    return this.limit(n).collect();
  }
  async show(n = 8) {
    console.table(await this.head(n));
  }
  toArrow(options?: ArrowOptions) {
    return toArrow(this, options);
  }
  writeCsv(path: string, options?: WriteCsvOptions) {
    return writeCsv(this, path, options);
  }
  writeJson(path: string, options?: WriteJsonOptions) {
    return writeJson(this, path, options);
  }
  writeParquet(path: string, options?: WriteParquetOptions) {
    return writeParquet(this, path, options);
  }
  writeLance(path: string, options?: WriteLanceOptions) {
    return writeLance(this, path, options);
  }
  with_column(name: string, value: unknown) {
    return this.withColumn(name, value);
  }
  with_columns(fields: ColumnMap) {
    return this.withColumns(fields);
  }
  count_rows() {
    return this.countRows();
  }
  to_pylist() {
    return this.collect();
  }
  to_pydict() {
    return this.toColumns();
  }
}

function columnReduction(
  parent: Plan,
  keys: Expr[],
  op: Reduction,
  items: Selection[],
): DataFrame {
  const columns = exprs(items);
  const build = (input: Plan, selected: Expr[]) => {
    const aggs = selected.map((e) => e.reduce(op));
    return keys.length
      ? groupPlan(input, keys, aggs)
      : aggregatePlan(input, [], aggs);
  };
  if (columns.length) return new DataFrame(build(parent, columns));
  const all = (names: string[]) =>
    names.filter((n) => !keys.some((k) => k.name === n)).map((n) => col(n));
  if (parent.names) return new DataFrame(build(parent, all(parent.names)));
  return new DataFrame({
    label: op + " [all values]",
    parents: [parent],
    async *run(ctx) {
      // Discover the schema in the same pass even when the source is a one-shot stream.
      const input = parent
        .run({ ...ctx, projection: undefined })
        [Symbol.asyncIterator]();
      try {
        const first = await input.next();
        if (first.done) return;
        const batch = first.value;
        const replay: Plan = {
          label: "Input",
          parents: [],
          async *run() {
            yield batch;
            while (true) {
              const next = await input.next();
              if (next.done) return;
              yield next.value;
            }
          },
        };
        yield* build(replay, all(batch.names)).run(ctx);
      } finally {
        await input.return?.();
      }
    },
  });
}
export class GroupedDataFrame {
  constructor(
    private frame: DataFrame,
    private keys: Expr[],
  ) {}
  agg(...items: (Expr | readonly Expr[])[]) {
    return new DataFrame(groupPlan(this.frame.plan, this.keys, items.flat()));
  }
  private reduceColumns(op: Reduction, items: Selection[]) {
    return columnReduction(this.frame.plan, this.keys, op, items);
  }
  count(...items: Selection[]) {
    return this.reduceColumns("count", items);
  }
  countRows() {
    return this.agg(countRows());
  }
  sum(...items: Selection[]) {
    return this.reduceColumns("sum", items);
  }
  mean(...items: Selection[]) {
    return this.reduceColumns("mean", items);
  }
  min(...items: Selection[]) {
    return this.reduceColumns("min", items);
  }
  max(...items: Selection[]) {
    return this.reduceColumns("max", items);
  }
}
export const fromQueryResult = DataFrame.fromQueryResult;
/** Open a fresh query cursor for each execution of the plan. */
export function fromQueryStream<R extends object>(open: QueryOpener<R>) {
  return new DataFrame<QueryRecord<R>>(queryStreamPlan(open));
}
export function fromRows<R extends object>(
  rows: readonly R[],
): DataFrame<RowOf<R>>;
export function fromRows(
  rows: readonly object[],
  columns: readonly string[],
): DataFrame;
export function fromRows(
  input: readonly object[],
  columns?: readonly string[],
): DataFrame {
  const rows = input as readonly Row[];
  const names = unique(columns ?? namesOf(rows));
  const data = rows.map((r) => project(r, names));
  return new DataFrame(
    scan(`Rows (${data.length}) [${names.join(", ")}]`, () => data, names),
  );
}
export function fromColumns<C extends Columns>(
  columns: C,
): DataFrame<Cells<C>> {
  const names = unique(Object.keys(columns));
  const n = integer(Object.values(columns)[0]?.length ?? 0, "column length");
  if (names.some((k) => columns[k].length !== n))
    throw new Error("Columns must have equal lengths");
  // Snapshot the inputs once. Build rows only for the requested columns and batches.
  const data = new Map(
    names.map((name) => {
      const values = columns[name];
      return [
        name,
        Array.isArray(values)
          ? values.slice()
          : Array.from({ length: n }, (_, i) => values[i]),
      ] as const;
    }),
  );
  return new DataFrame<Cells<C>>({
    label: `Rows (${n}) [${names.join(", ")}]`,
    names,
    parents: [],
    async *run(ctx) {
      const selected = ctx.projection ?? names;
      if (ctx.projection) requireColumns(names, selected);
      if (!n || ctx.schemaOnly) {
        yield new Batch(selected, [], ctx);
        return;
      }
      const inputs = selected.map((name) => data.get(name)!);
      for (let start = 0; start < n; start += ctx.batchSize) {
        ctx.signal?.throwIfAborted();
        const stop = Math.min(start + ctx.batchSize, n);
        yield new Batch(
          selected,
          rowsFromColumns(selected, inputs, start, stop),
          ctx,
        );
      }
    },
  });
}
export function fromArrow(table: Table | RecordBatch) {
  return fromRows(
    table.toArray(),
    table.schema.fields.map((f) => f.name),
  );
}
export function fromSource(
  source: Source,
  columns?: readonly string[],
  label = "Source",
) {
  return new DataFrame(scan(label, source, columns));
}
export function range<K extends string = "id">(
  start: number,
  end?: number,
  step = 1,
  column: K = "id" as K,
): DataFrame<Record<K, number>> {
  const stop = end ?? start,
    first = end == null ? 0 : start;
  if (![first, stop, step].every(Number.isSafeInteger) || !step)
    throw new RangeError("Expected integral bounds and a nonzero step");
  const names = unique([column]);
  return new DataFrame<Record<K, number>>({
    label: "Range",
    names,
    parents: [],
    async *run(ctx) {
      let next = first;
      const more = () => (step > 0 ? next < stop : next > stop);
      if (ctx.schemaOnly || !more()) {
        yield new Batch(names, [], ctx);
        return;
      }
      while (more()) {
        ctx.signal?.throwIfAborted();
        const rows: Row[] = [];
        while (rows.length < ctx.batchSize && more()) {
          rows.push({ [column]: next });
          next += step;
        }
        yield new Batch(names, rows, ctx);
      }
    },
  });
}
export function concat(frames: readonly DataFrame[]) {
  if (!frames.length) throw new Error("Expected DataFrames");
  return frames.reduce((a, b) => a.concat(b));
}
export function aggregate(op: Reduction, input: Column) {
  return asExpr(input).reduce(op);
}
