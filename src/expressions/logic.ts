import { bool } from "../core.js";
import { Expr, lit, literal, refs, type Scope } from "../expr.js";
import { SelectedBatch, type Batch } from "./batch.js";
export function scopeOf(inputs: Expr[]): Scope {
  const scopes = new Set(inputs.map((e) => e.scope));
  if (scopes.has("aggregate") && (scopes.has("row") || scopes.has("window"))) {
    throw new Error("Use over() to mix aggregates and rows");
  }
  if (scopes.has("aggregate")) {
    return "aggregate";
  }
  if (scopes.has("window")) {
    return "window";
  }
  return scopes.has("row") ? "row" : "literal";
}
function valueAtIndex(values: unknown[], i: number) {
  return values.length === 1 ? values[0] : values[i];
}
export function combine<T>(
  inputs: Expr[],
  fn: (...values: unknown[]) => T,
  skipNulls = true,
  name = inputs[0]?.name ?? "literal",
) {
  const scope = scopeOf(inputs);
  return new Expr<T>(name, refs(inputs), scope, async (batch) => {
    const columns = await Promise.all(inputs.map((e) => batch.eval(e)));
    const n = scope === "literal" || scope === "aggregate" ? 1 : batch.length;
    // Unary transforms and binary arithmetic need no argument array per row.
    if (columns.length === 1 || columns.length === 2) {
      const [left, right] = columns;
      const out = new Array<unknown>(n);
      for (let i = 0; i < n; i++) {
        const a = valueAtIndex(left, i);
        if (right) {
          const b = valueAtIndex(right, i);
          out[i] =
            skipNulls && (a == null || b == null) ? null : (fn(a, b) ?? null);
        } else {
          out[i] = skipNulls && a == null ? null : (fn(a) ?? null);
        }
      }
      return out;
    }
    return Array.from({ length: n }, (_, i) => {
      const args = columns.map((v) => valueAtIndex(v, i));
      return skipNulls && args.some((x) => x == null)
        ? null
        : (fn(...args) ?? null);
    });
  });
}

export function coalesce(...args: unknown[]) {
  return args.length
    ? fallback(args.map(literal), (v) => v == null)
    : lit(null);
}

function selectedValues(batch: Batch, expr: Expr, indices: number[]) {
  const selected =
    indices.length === batch.length ? batch : new SelectedBatch(batch, indices);
  return selected.vector(expr);
}

export function fallback(
  args: Expr[],
  missing: (value: unknown) => boolean,
): Expr {
  const scope = scopeOf(args);
  return new Expr(args[0].name, refs(args), scope, async (batch) => {
    if (scope === "literal" || scope === "aggregate") {
      let values = await batch.eval(args[0]);
      for (let i = 1; i < args.length && missing(values[0]); i++) {
        values = await batch.eval(args[i]);
      }
      return values;
    }
    const output = (await batch.vector(args[0])).slice();
    let pending = output.flatMap((value, i) => (missing(value) ? [i] : []));
    for (let i = 1; i < args.length && pending.length; i++) {
      const values = await selectedValues(batch, args[i], pending);
      pending = pending.filter((index, j) => {
        output[index] = values[j];
        return missing(values[j]);
      });
    }
    return output;
  });
}
export function struct(fields: Record<string, unknown>) {
  const names = Object.keys(fields);
  return combine(
    Object.values(fields).map(literal),
    (...v) => Object.fromEntries(names.map((n, i) => [n, v[i]])),
    false,
    "struct",
  );
}
export function makeList(...args: unknown[]) {
  return combine(args.map(literal), (...v) => v, false, "list");
}
export function concatStr(...args: unknown[]) {
  return combine(args.map(literal), (...v) => v.join(""));
}
export function when(condition: Expr, then: unknown) {
  return { otherwise: (other: unknown) => conditional(condition, then, other) };
}
export function conditional(
  condition: Expr,
  then: unknown,
  otherwise: unknown,
): Expr {
  const yes = literal(then),
    no = literal(otherwise);
  const inputs = [condition, yes, no],
    scope = scopeOf(inputs);
  if (scope === "literal" || scope === "aggregate") {
    return new Expr(yes.name, refs(inputs), scope, async (batch) => {
      const [test] = await batch.eval(condition);
      return test == null ? [null] : batch.eval(bool(test) ? yes : no);
    });
  }
  // Evaluate branches only for the rows that selected them, including fallible UDFs.
  return new Expr(yes.name, refs(inputs), scope, async (b) => {
    const mask = await b.vector(condition),
      out = Array<unknown>(b.length).fill(null);
    for (const [match, expr] of [
      [true, yes],
      [false, no],
    ] as const) {
      const indices = mask.flatMap((v, i) => (bool(v) === match ? [i] : []));
      if (!indices.length) {
        continue;
      }
      const values = await selectedValues(b, expr, indices);
      indices.forEach((idx, i) => {
        out[idx] = values[i];
      });
    }
    return out;
  });
}

// False settles AND, true settles OR. A null on the left still needs the right operand.
export function logical(left: Expr, right: Expr, decisive: boolean) {
  const inputs = [left, right];
  const scope = scopeOf(inputs);
  function merge(a: boolean | null, value: unknown) {
    const b = bool(value);
    if (b === decisive) {
      return decisive;
    }
    return a == null || b == null ? null : !decisive;
  }
  return new Expr<boolean | null>(
    left.name,
    refs(inputs),
    scope,
    async (batch) => {
      if (scope === "literal" || scope === "aggregate") {
        const a = bool((await batch.eval(left))[0]);
        return a === decisive ? [a] : [merge(a, (await batch.eval(right))[0])];
      }
      const values = (await batch.vector(left)).map(bool);
      const pending: number[] = [];
      for (let i = 0; i < values.length; i++) {
        if (values[i] !== decisive) {
          pending.push(i);
        }
      }
      if (pending.length) {
        const other = await selectedValues(batch, right, pending);
        pending.forEach((index, i) => {
          values[index] = merge(values[index], other[i]);
        });
      }
      return values;
    },
  );
}
