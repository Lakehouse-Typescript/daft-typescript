import { requireColumns, type Context, type Row } from "../core.js";
import type { Expr } from "../expr.js";
export class Batch {
  private readonly cache = new Map<Expr, Promise<unknown[]>>();
  constructor(
    readonly names: string[],
    readonly rows: Row[],
    readonly ctx: Context,
  ) {}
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
      ? Array(this.rows.length).fill(values[0])
      : values;
  }
  async vectors(exprs: Expr[]): Promise<unknown[][]> {
    return Promise.all(exprs.map((e) => this.vector(e)));
  }
  subset(indices: number[]) {
    return new Batch(
      this.names,
      indices.map((i) => this.rows[i]),
      this.ctx,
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
