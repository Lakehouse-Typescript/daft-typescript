import {
  bool,
  context,
  requireColumns,
  type Columns,
  type ExecutionOptions,
  type Field,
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
  cachePlan,
  explain,
  materialize,
  materializeColumns,
  resolveColumns,
  schemaNames,
  selectPlan,
  slicePlan,
  transform,
  type Plan,
} from "./plan.js";
import { sortPlan } from "./sort.js";
import {
  queryResultPlan,
  queryStreamPlan,
  type QueryBatchOpener,
  type QueryVector,
  type QueryColumns,
  type QueryOpener,
  type QueryResult,
} from "./query.js";
import {
  asOfPlan,
  type AsOfOptions,
  explodePlan,
  joinPlan,
  pivotPlan,
  samplePlan,
  setPlan,
  unpivotPlan,
  type ExplodeOptions,
  type JoinOptions,
  type PivotLabel,
} from "./relational.js";
import {
  intoArrowBatches,
  toArrow,
  toArrowStream,
  writeArrow,
  writeCsv,
  writeJson,
  writeLance,
  toParquetStream,
  writeParquet,
  type WriteCsvOptions,
  type WriteJsonOptions,
  type WriteLanceOptions,
  type ParquetStreamOptions,
  type WriteParquetOptions,
  type ArrowOptions,
  type ArrowStreamOptions,
  type WriteArrowOptions,
} from "./storage.js";
import type { Reduction } from "./aggregate.js";
import { inspectFields, profilePlan } from "./profile.js";
import { GroupedOperations } from "./frame/groups.js";
import { columnReduction } from "./frame/group-reduction.js";
import {
  fromColumns,
  fromRows,
  type Normalize,
} from "./frame/sources.js";
import {
  distinctPlan,
  mapPlan,
  type BatchMapper,
  type MapOptions,
} from "./frame/operations.js";
export { fromRows, fromColumns, range, fromSource } from "./frame/sources.js";
export { fromArrow, type ArrowBatchSource } from "./frame/arrow.js";
export class GroupedDataFrame extends GroupedOperations {
  constructor(frame: DataFrame, keys: Expr[]) {
    super(frame.plan, keys, (plan) => new DataFrame(plan));
  }
}
export type { BatchMapper, MapOptions } from "./frame/operations.js";

function expressions(items: readonly Selection[]) {
  const list = exprs(items);
  if (!list.length) {
    throw new Error("Expected at least one expression");
  }
  return list;
}
function list<T>(items: T | readonly T[]): readonly T[] {
  return Array.isArray(items) ? items : [items as T];
}
export type ColumnMap = Record<string, unknown>;
type ColumnLabel<C> = C extends { readonly name: infer N extends string }
  ? N
  : C & string;
type Slots<C> = keyof C & `${number}`;

// A choice in one slot supplies just one name. Keep fixed siblings required.
type FixedLabel<N extends string, All = N> = N extends unknown
  ? [All] extends [N]
    ? Record<never, never> extends Record<N, unknown>
      ? never
      : N
    : never
  : never;
type CellAt<R extends readonly unknown[], I> = [R] extends [never]
  ? unknown
  : I extends keyof R
    ? R[I]
    : R[number];
type PositionalRow<
  C extends QueryColumns,
  R extends readonly unknown[],
> = C extends QueryColumns
  ? {
      [I in Slots<C> as FixedLabel<ColumnLabel<C[I]>>]: CellAt<R, I>;
    } & (number extends C["length"]
      ? Partial<Record<ColumnLabel<C[number]>, CellAt<R, number>>>
      : string extends ColumnLabel<C[number]>
        ? Partial<Record<string, CellAt<R, number>>>
        : { [I in Slots<C> as ColumnLabel<C[I]>]?: CellAt<R, I> })
  : never;

// A variadic tuple exposes indexed keys for its prefix only.
type FixedSuffix<
  C extends readonly string[],
  Found extends string = never,
> = C extends readonly [
  ...infer Rest extends string[],
  infer Last extends string,
]
  ? FixedSuffix<Rest, Found | FixedLabel<Last>>
  : Found;
type FixedKeys<C extends readonly string[]> =
  | {
      [I in Slots<C>]: FixedLabel<C[I]>;
    }[Slots<C>]
  | (number extends C["length"] ? FixedSuffix<C> : never);
type Selected<R, C extends readonly string[]> = C extends readonly string[]
  ? Required<Pick<R, keyof R & FixedKeys<C>>> &
      Partial<Pick<R, keyof R & C[number]>>
  : never;
type QueryRecord<R extends object, C extends QueryColumns> = [R] extends [
  readonly unknown[],
]
  ? PositionalRow<C, R>
  : {
      [K in keyof R as K extends string ? K : never]: Exclude<R[K], undefined>;
    };
type AddedValue<V> = V extends Expr<infer U> ? U | null : Normalize<V>;
type Added<F extends ColumnMap> = { [K in keyof F]: AddedValue<F[K]> };
type Updated<T extends Row, F extends ColumnMap> = Omit<T, keyof F> & Added<F>;
// Only one key is written, even when its name is a union.
type Written<T extends Row, K extends string, V> = K extends unknown
  ? Record<never, never> extends Record<K, unknown>
    ? { [P in keyof T]: P extends K ? T[P] | AddedValue<V> : T[P] } & Row
    : Updated<T, Record<K, V>>
  : never;
export class DataFrame<T extends Row = Row> implements AsyncIterable<T> {
  constructor(readonly plan: Plan) {}
  static fromRows<R extends object>(rows: readonly R[]) {
    return fromRows(rows);
  }
  static fromQueryResult<const Q extends QueryResult>(result: Q) {
    return new DataFrame<QueryRecord<Q["rows"][number], Q["columns"]>>(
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
  select<const C extends readonly (keyof T & string)[]>(
    ...items: C
  ): DataFrame<Selected<T, C>>;
  select<const C extends readonly (keyof T & string)[]>(
    items: C,
  ): DataFrame<Selected<T, C>>;
  select(...items: Selection[]): DataFrame;
  select(...items: Selection[]): DataFrame {
    return new DataFrame(selectPlan(this.plan, expressions(items)));
  }
  withColumn<K extends string, V>(
    name: K,
    value: V,
  ): DataFrame<Written<T, K, V>>;
  withColumn(name: string, value: unknown): DataFrame {
    return this.withColumns({ [name]: value });
  }
  withColumns<F extends ColumnMap>(fields: F): DataFrame<Updated<T, F>> {
    const items = Object.entries(fields).map(([n, v]) =>
      (v instanceof Expr ? v : lit(v)).alias(n),
    );
    return new DataFrame<Updated<T, F>>(selectPlan(this.plan, items, "extend"));
  }
  rename(mapping: Record<string, string>) {
    return new DataFrame(
      resolveColumns(
        this.plan,
        "Rename",
        (input, names) => {
          requireColumns(names, Object.keys(mapping));
          const fields = names.map((n) =>
            Object.hasOwn(mapping, n) ? col(n).alias(mapping[n]) : col(n),
          );
          return { ...selectPlan(input, fields, "columns"), label: "Rename" };
        },
        { forwardLimit: true, preservesArrow: true },
      ),
    );
  }
  withColumnRenamed(before: string, after: string) {
    return this.rename({ [before]: after });
  }
  exclude(...items: (string | readonly string[])[]) {
    const remove = items.flat();
    const label = `Exclude [${remove.join(", ")}]`;
    return new DataFrame(
      resolveColumns(
        this.plan,
        label,
        (input, names) => {
          requireColumns(names, remove);
          const fields = names
            .filter((n) => !remove.includes(n))
            .map((n) => col(n));
          return { ...selectPlan(input, fields, "columns"), label };
        },
        { forwardLimit: true, preservesArrow: true },
      ),
    );
  }
  drop(...items: string[]) {
    return this.exclude(...items);
  }
  filter(predicate: Expr) {
    if (predicate.scope === "aggregate") {
      throw new Error("Expected a row predicate");
    }
    return new DataFrame<T>(
      transform(
        this.plan,
        `Filter [${predicate.refs.join(", ")}]`,
        async (b, ctx) => {
          const mask = await b.vector(predicate);
          return b.filter((i) => bool(mask[i]) === true, ctx);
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
      transform(
        this.plan,
        label,
        async (b, ctx) => {
          requireColumns(b.names, names);
          const columns = names.length ? names : b.names;
          return new Batch(
            b.names,
            b.rows.filter((row) => !columns.some((n) => test(row[n]))),
            ctx,
            b.arrowSchema,
          );
        },
        { uses: names.length ? names : undefined, preservesNames: true },
      ),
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
    return new DataFrame<T>(distinctPlan(this.plan, exprs(on)));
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
    if (!aggs.length || aggs.some((e) => e.scope !== "aggregate")) {
      throw new Error("Expected aggregate expressions");
    }
    return this.select(aggs);
  }
  private reduceColumns(op: Reduction, items: Selection[]) {
    return new DataFrame(columnReduction(this.plan, [], op, items));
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
    return new DataFrame(
      unpivotPlan(this.plan, list(ids), list(values), variableName, valueName),
    );
  }
  pivot(
    groupBy: Selection,
    column: string,
    value: string,
    op: Reduction = "sum",
    labels?: readonly PivotLabel[],
  ) {
    return new DataFrame(
      pivotPlan(this.plan, expressions([groupBy]), column, value, op, labels),
    );
  }
  mapBatches(fn: BatchMapper, options: MapOptions = {}) {
    return new DataFrame(mapPlan(this.plan, fn, options));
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
    return (await materializeColumns(this.plan, context(options))) as {
      [K in keyof T]: T[K][];
    };
  }
  toPyDict(options?: ExecutionOptions) {
    return this.toColumns(options);
  }
  async columnNames() {
    return [...(await schemaNames(this.plan, context()))];
  }
  async schema(options?: ExecutionOptions): Promise<Field[]> {
    const fields = await inspectFields(this.plan, context(options));
    return fields.map((f) => f.finish());
  }
  describe() {
    return new DataFrame(profilePlan(this.plan, false));
  }
  summarize() {
    return new DataFrame(profilePlan(this.plan, true));
  }
  async countRows(options?: ExecutionOptions) {
    const ctx = { ...context(options), projection: [] };
    let n = 0;
    for await (const batch of this.plan.run(ctx)) {
      ctx.signal?.throwIfAborted();
      n += batch.length;
    }
    ctx.signal?.throwIfAborted();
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
  intoArrowBatches(options?: ArrowOptions & ExecutionOptions) {
    return intoArrowBatches(this, options);
  }
  toArrowStream(options?: ArrowStreamOptions) {
    return toArrowStream(this, options);
  }
  writeArrow(path: string, options?: WriteArrowOptions) {
    return writeArrow(this, path, options);
  }
  writeCsv(path: string, options?: WriteCsvOptions) {
    return writeCsv(this, path, options);
  }
  writeJson(path: string, options?: WriteJsonOptions) {
    return writeJson(this, path, options);
  }
  toParquetStream(options: ParquetStreamOptions) {
    return toParquetStream(this, options);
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

export const fromQueryResult = DataFrame.fromQueryResult;
/** Open a fresh query cursor for each execution of the plan. */
export function fromQueryStream<
  R extends object,
  const C extends QueryColumns = QueryColumns,
>(open: QueryOpener<R, C>): DataFrame<QueryRecord<R, C>>;
export function fromQueryStream<
  const V extends readonly QueryVector[],
  const C extends QueryColumns = QueryColumns,
>(open: QueryBatchOpener<V, C>): DataFrame<
  PositionalRow<C, { [I in keyof V]: ReturnType<V[I]["get"]> }>
>;
export function fromQueryStream(open: QueryOpener<object> | QueryBatchOpener) {
  return new DataFrame(queryStreamPlan(open));
}
export function concat(frames: readonly DataFrame[]) {
  if (!frames.length) {
    throw new Error("Expected DataFrames");
  }
  return frames.reduce((a, b) => a.concat(b));
}
export function aggregate(op: Reduction, input: Column) {
  return asExpr(input).reduce(op);
}
