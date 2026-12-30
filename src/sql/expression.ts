import type { Expr as SqlNode, ExprCall } from "pgsql-ast-parser";
import {
  type Expr,
  arithmetic,
  col,
  lit,
  countRows,
  reduction,
  coalesce,
  when,
} from "../expr.js";
import { SqlSum } from "../aggregate.js";
import { compare, equal, numberValue } from "../core.js";

function sqlEqual(a: unknown, b: unknown): boolean {
  // Mixed relational comparisons use the exact value represented by each
  // operand, including integral doubles beyond Number.MAX_SAFE_INTEGER.
  if (
    (typeof a === "bigint" && typeof b === "number") ||
    (typeof b === "bigint" && typeof a === "number")
  ) {
    return compare(a, b) === 0;
  }
  return equal(a, b);
}

// Use the number key only when it represents this exact integer. Adjacent
// bigints can otherwise round to the same double beyond the safe range.
export function sqlKey(value: unknown) {
  if (typeof value !== "bigint") {
    return value;
  }
  const numeric = Number(value);
  return sqlEqual(value, numeric) ? numeric : value;
}

function sqlFloat(value: unknown) {
  if (typeof value !== "bigint") {
    return numberValue(value);
  }
  const n = Number(value);
  if (!Number.isFinite(n) || BigInt(n) !== value) {
    throw new RangeError(
      "SQL cannot represent this bigint exactly as a floating-point number",
    );
  }
  return n;
}

function fractional(value: unknown) {
  return Number.isFinite(value) && !Number.isInteger(value);
}

function sqlConcat(a: unknown, b: unknown) {
  if (Array.isArray(a) && Array.isArray(b)) {
    return [...a, ...b];
  }
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    const joined = new Uint8Array(a.length + b.length);
    joined.set(a);
    joined.set(b, a.length);
    return joined;
  }
  const scalar = (x: unknown) =>
    typeof x === "string" ||
    typeof x === "number" ||
    typeof x === "bigint" ||
    typeof x === "boolean";
  if (scalar(a) && scalar(b)) {
    return String(a) + String(b);
  }
  throw new TypeError("SQL || expects scalars, two lists or two binary values");
}

function sqlArithmetic(
  a: unknown,
  b: unknown,
  op: "+" | "-" | "*" | "/" | "%",
) {
  if (
    typeof a === "bigint" &&
    typeof b === "number" &&
    Number.isSafeInteger(b)
  ) {
    return arithmetic(a, BigInt(b), op);
  }
  if (
    typeof b === "bigint" &&
    typeof a === "number" &&
    Number.isSafeInteger(a)
  ) {
    return arithmetic(BigInt(a), b, op);
  }
  if (
    (typeof a === "bigint" && fractional(b)) ||
    (typeof b === "bigint" && fractional(a))
  ) {
    return arithmetic(sqlFloat(a), sqlFloat(b), op);
  }
  const result = arithmetic(a, b, op);
  // Recompute overflow from the original operands, before rounding loses a bit.
  if (
    (op === "+" || op === "-" || op === "*") &&
    !Number.isSafeInteger(result) &&
    typeof a === "number" &&
    typeof b === "number" &&
    Number.isSafeInteger(a) &&
    Number.isSafeInteger(b)
  ) {
    return arithmetic(BigInt(a), BigInt(b), op);
  }
  return result;
}

export interface Bindings {
  aggregate: (node: ExprCall, value: Expr) => Expr;
  aliases?: Map<string, Expr>;
}

const reductions = new Map<string, (x: Expr, distinct: boolean) => Expr>([
  [
    "count",
    (x, distinct) => {
      if (distinct) {
        return x.apply(sqlKey).countDistinct();
      }
      return x.name === "*" ? countRows() : x.count();
    },
  ],
  [
    "sum",
    (input) =>
      reduction({ input, op: "sum", ddof: 1, create: () => new SqlSum() }),
  ],
  ["max", (x) => x.max()],
  ["min", (x) => x.min()],
  ["mean", (x) => x.mean()],
  ["avg", (x) => x.mean()],
  ["median", (x) => x.median()],
  ["stddev", (x) => x.stddev()],
  ["array_agg", (x) => x.listAgg()],
]);

function call(node: ExprCall, bindings?: Bindings): Expr {
  const name = node.function.name.toLowerCase();
  if (
    node.over ||
    node.filter ||
    node.orderBy ||
    node.withinGroup ||
    node.function.schema ||
    (node.distinct === "distinct" && name !== "count")
  ) {
    throw new Error(`Unsupported SQL modifiers for ${name}`);
  }
  const reduce = reductions.get(name);
  if (reduce) {
    if (node.args.length !== 1) {
      throw new Error(`Expected one argument to ${name}`);
    }
    // Aggregate arguments refer to the input, even when an output alias shares a name.
    const value = reduce(
      expression(node.args[0]),
      node.distinct === "distinct",
    );
    return bindings?.aggregate(node, value) ?? value;
  }
  const args = node.args.map((arg) => expression(arg, bindings));
  if (name === "coalesce" && args.length) {
    return coalesce(...args);
  }
  if (args.length !== 1) {
    throw new Error(`Expected one argument to ${name}`);
  }
  const x = args[0];
  switch (name) {
    case "length":
      return x.str.length();
    case "upper":
      return x.str.upper();
    case "lower":
      return x.str.lower();
    case "trim":
      return x.str.strip();
    case "abs":
      return x.apply((v) => {
        if (typeof v === "bigint") {
          return v < 0n ? -v : v;
        }
        return Math.abs(numberValue(v));
      });
    case "round":
      return x.apply((v) => {
        if (typeof v === "bigint") {
          return v;
        }
        const n = numberValue(v);
        const rounded = Math.sign(n) * Math.round(Math.abs(n));
        return rounded === 0 ? 0 : rounded;
      });
    case "sqrt":
      return x.apply((v) => Math.sqrt(sqlFloat(v)));
    case "image_width":
      return x.image.width();
    case "image_height":
      return x.image.height();
    default:
      throw new Error(`Unsupported SQL function: ${name}`);
  }
}
function sqlLiteral(node: SqlNode) {
  switch (node.type) {
    case "null":
      return null;
    case "integer":
      if (Number.isSafeInteger(node.value)) {
        return node.value;
      }
      if ("digits" in node && typeof node.digits === "string") {
        return BigInt(node.digits);
      }
      throw new RangeError("Expected the exact SQL integer token");
    case "numeric":
    case "string":
    case "boolean":
      return node.value;
  }
}

function sqlIn(input: Expr, right: SqlNode, compile: (node: SqlNode) => Expr) {
  // The parser unwraps a single candidate. Index literal lists once per
  // plan and use SQL's three-valued OR for any row-dependent comparisons.
  if (right.type !== "list") {
    return input.zip(compile(right), sqlEqual);
  }
  const constants: unknown[] = [];
  const tests: Expr[] = [];
  for (const item of right.expressions) {
    const value = sqlLiteral(item);
    if (value === undefined) {
      tests.push(input.zip(compile(item), sqlEqual));
    } else {
      constants.push(sqlKey(value));
    }
  }
  if (constants.length) {
    tests.push(input.apply(sqlKey).isIn(constants));
  }
  return tests.reduce((a, b) => a.or(b));
}

function binary(
  node: Extract<SqlNode, { type: "binary" }>,
  compile: (node: SqlNode) => Expr,
) {
  const x = compile(node.left);
  const op = node.op;
  if (op === "IN" || op === "NOT IN") {
    const match = sqlIn(x, node.right, compile);
    return op === "IN" ? match : match.not();
  }
  const y = compile(node.right);
  switch (op) {
    case "||":
      return x.zip(y, sqlConcat);
    case "+":
    case "-":
    case "*":
    case "/":
    case "%":
      return x.zip(y, (a, b) => sqlArithmetic(a, b, op));
    case "=":
      return x.zip(y, sqlEqual);
    case "!=":
      return x.zip(y, sqlEqual).not();
    case ">":
      return x.gt(y);
    case "<":
      return x.lt(y);
    case ">=":
      return x.gte(y);
    case "<=":
      return x.lte(y);
    case "AND":
      return x.and(y);
    case "OR":
      return x.or(y);
  }
  throw new Error(`Unsupported SQL operator: ${node.op}`);
}

export function expression(node: SqlNode, bindings?: Bindings): Expr {
  const compile = (child: SqlNode) => expression(child, bindings);
  const literal = sqlLiteral(node);
  if (literal !== undefined) {
    return lit(literal);
  }
  switch (node.type) {
    case "ref":
      if (node.table) {
        throw new Error("Use unqualified column names in SQL");
      }
      return bindings?.aliases?.get(node.name) ?? col(node.name);
    case "call":
      return call(node, bindings);
    case "unary": {
      const x = compile(node.operand);
      switch (node.op) {
        case "NOT":
          return x.not();
        case "IS NULL":
          return x.isNull();
        case "IS NOT NULL":
          return x.notNull();
        case "-":
          return x.apply((v) => (typeof v === "bigint" ? -v : -numberValue(v)));
        case "+":
          return x;
        case "IS TRUE":
          return x.eqNullSafe(true);
        case "IS FALSE":
          return x.eqNullSafe(false);
        case "IS NOT TRUE":
          return x.eqNullSafe(true).not();
        case "IS NOT FALSE":
          return x.eqNullSafe(false).not();
      }
      break;
    }
    case "binary":
      return binary(node, compile);
    case "ternary": {
      const between = compile(node.value).between(
        compile(node.lo),
        compile(node.hi),
      );
      return node.op === "BETWEEN" ? between : between.not();
    }
    case "case": {
      let result: Expr = node.else ? compile(node.else) : lit(null);
      for (const w of [...node.whens].reverse()) {
        const condition = node.value
          ? compile(node.value).zip(compile(w.when), sqlEqual)
          : compile(w.when);
        result = when(condition.fillNull(false), compile(w.value)).otherwise(
          result,
        );
      }
      return result;
    }
  }
  throw new Error(`Unsupported SQL expression: ${node.type}`);
}
