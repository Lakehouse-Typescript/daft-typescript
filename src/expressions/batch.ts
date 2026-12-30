import {
  requireColumns,
  columnReader,
  valueAt,
  type Context,
  type Row,
} from "../core.js";
import { RecordBatch, schema, type Schema } from "arrow-typescript";
import type { Expr } from "../expr.js";

interface ColumnBlock {
  columns: unknown[][];
  start: number;
  length: number;
}

export class Batch {
  private readonly cache = new Map<Expr, Promise<unknown[]>>();
  constructor(
    readonly names: string[],
    private data: Row[] | ColumnBlock | RecordBatch,
    readonly ctx: Context,
    readonly arrowSchema?: Schema,
  ) {
    if ("numRows" in data) {
      this.arrowSchema = data.schema;
    }
  }
  get record() {
    return "numRows" in this.data ? this.data : undefined;
  }
  get length() {
    return "numRows" in this.data ? this.data.numRows : this.data.length;
  }
  // A scan can borrow a slice of the input columns. Only row consumers need
  // objects, and mutations to those objects must stay local to this batch.
  get rows(): Row[] {
    if (!Array.isArray(this.data)) {
      const read = this.rowReader();
      const rows = new Array<Row>(this.length);
      for (let i = 0; i < rows.length; i++) {
        rows[i] = read(i);
      }
      this.data = rows;
    }
    return this.data;
  }
  rowReader() {
    const data = this.data;
    if ("numRows" in data) {
      return (i: number) => data.get(i)!;
    }
    return Array.isArray(data)
      ? (i: number) => data[i]
      : columnReader(this.names, data.columns, data.start);
  }
  column(name: string, values: unknown[] = []): unknown[] {
    if (Array.isArray(this.data)) {
      for (const row of this.data) {
        values.push(valueAt(row, name));
      }
      return values;
    }
    if ("numRows" in this.data) {
      const vector = this.data.getChild(name)!;
      for (let i = 0; i < vector.length; i++) {
        values.push(vector.get(i));
      }
      return values;
    }
    const { columns, start, length } = this.data;
    const input = columns[this.names.indexOf(name)];
    // Give expressions their own dense vector, including nulls for sparse cells.
    for (let i = 0; i < length; i++) {
      values.push(input[start + i] ?? null);
    }
    return values;
  }
  // Direct references, including aliases, can reuse input vectors. Retain
  // field hints on mixed projections too, never on a computed replacement.
  arrowProjection(names: string[], items: Expr[]) {
    if (!this.arrowSchema) {
      return;
    }
    const fields = new Map(this.arrowSchema.fields.map((f) => [f.name, f]));
    const projections = new Map(items.map((e) => [e.name, e.sourceColumn]));
    const sources = names.map((name) =>
      projections.has(name) ? projections.get(name) : name,
    );
    const kept = sources.flatMap((source, i) => {
      const f = source && fields.get(source);
      return f ? [{ ...f, name: names[i] }] : [];
    });
    const selected = schema(kept, this.arrowSchema.metadata);
    const input = this.record;
    const record =
      input && kept.length === names.length
        ? new RecordBatch(
            selected,
            sources.map((source) => input.getChild(source!)!),
            input.numRows,
            input.metadata,
          )
        : undefined;
    return { schema: selected, record };
  }
  private cached(expr: Expr): Promise<unknown[]> | undefined {
    const own = this.cache.get(expr);
    if (own || !(this instanceof SelectedBatch)) {
      return own;
    }
    // Reuse values already requested by a predicate or a sibling projection.
    const parent = this.source.cached(expr);
    if (!parent || expr.scope === "literal") {
      return parent;
    }
    const selected = parent.then((values) =>
      this.indices.map((i) => values[i]),
    );
    this.cache.set(expr, selected);
    return selected;
  }
  eval(expr: Expr): Promise<unknown[]> {
    const cached = this.cached(expr);
    if (cached) {
      return cached;
    }
    this.ctx.signal?.throwIfAborted();
    requireColumns(this.names, expr.refs);
    const promise = Promise.resolve(expr.evaluate(this));
    this.cache.set(expr, promise);
    return promise;
  }
  async vector(expr: Expr): Promise<unknown[]> {
    const values = await this.eval(expr);
    return expr.scope === "literal" || expr.scope === "aggregate"
      ? Array(this.length).fill(values[0])
      : values;
  }
  async vectors(exprs: Expr[]): Promise<unknown[][]> {
    return Promise.all(exprs.map((e) => this.vector(e)));
  }
  slice(start: number, length: number, ctx: Context) {
    const data = this.data;
    if ("numRows" in data) {
      const record =
        !start && length === data.numRows
          ? data
          : data.slice(start, start + length);
      return new Batch(this.names, record, ctx);
    }
    return new Batch(
      this.names,
      Array.isArray(data)
        ? data.slice(start, start + length)
        : { columns: data.columns, start: data.start + start, length },
      ctx,
      this.arrowSchema,
    );
  }
  filter(keep: (i: number) => boolean, ctx: Context) {
    if (Array.isArray(this.data)) {
      return new Batch(
        this.names,
        this.data.filter((_, i) => keep(i)),
        ctx,
        this.arrowSchema,
      );
    }
    const indices: number[] = [];
    for (let i = 0; i < this.length; i++) {
      if (keep(i)) {
        indices.push(i);
      }
    }
    return indices.length === this.length
      ? new Batch(this.names, this.data, ctx, this.arrowSchema)
      : this.subset(indices, ctx);
  }
  subset(indices: number[], ctx = this.ctx) {
    const data = this.data;
    if (Array.isArray(data)) {
      return new Batch(
        this.names,
        indices.map((i) => data[i]),
        ctx,
        this.arrowSchema,
      );
    }
    const columns =
      "numRows" in data
        ? data.columns.map((v) => indices.map((i) => v.get(i)))
        : data.columns.map((values) =>
            indices.map((i) => values[data.start + i]),
          );
    return new Batch(
      this.names,
      { columns, start: 0, length: indices.length },
      ctx,
      this.arrowSchema,
    );
  }
}

// A window reorders and slices rows. Evaluate row inputs in the original
// batch so overlapping frames and separate windows share the same values.
export class WindowBatch extends Batch {
  constructor(
    private readonly source: Batch,
    private readonly indices: number[],
  ) {
    super(
      source.names,
      indices.map((i) => source.rows[i]),
      source.ctx,
    );
  }

  override async eval(expr: Expr): Promise<unknown[]> {
    if (expr.scope === "literal") {
      return this.source.eval(expr);
    }
    if (expr.scope !== "row") {
      return super.eval(expr);
    }
    const values = await this.source.eval(expr);
    return this.indices.map((i) => values[i]);
  }

  frame(start: number, end: number) {
    return new WindowBatch(this.source, this.indices.slice(start, end));
  }
}

// Branches select rows before evaluating fallible casts and callbacks.
// Only the window itself needs the complete input to resolve positions.
export class SelectedBatch extends Batch {
  constructor(
    readonly source: Batch,
    readonly indices: number[],
  ) {
    super(
      source.names,
      indices.map((i) => source.rows[i]),
      source.ctx,
    );
  }
}
