import {
  parse,
  type Expr as SqlNode,
  type ExprCall,
  type SelectStatement,
} from "pgsql-ast-parser";
import { Expr, col, lit, coalesce, countRows, when } from "./expr.js";
import { DataFrame, fromRows } from "./frame.js";

function call(node: ExprCall): Expr {
  const name = node.function.name.toLowerCase();
  if (
    node.over ||
    node.filter ||
    node.orderBy ||
    node.withinGroup ||
    node.function.schema ||
    (node.distinct === "distinct" && name !== "count")
  )
    throw new Error(`Unsupported SQL modifiers for ${name}`);
  const args = node.args.map(expression);
  if (name === "coalesce" && args.length) return coalesce(...args);
  if (args.length !== 1) throw new Error(`Expected one argument to ${name}`);
  const x = args[0];
  switch (name) {
    case "count":
      return node.distinct === "distinct"
        ? x.countDistinct()
        : x.name === "*"
          ? countRows()
          : x.count();
    case "sum":
      return x.sum();
    case "max":
      return x.max();
    case "min":
      return x.min();
    case "mean":
    case "avg":
      return x.mean();
    case "median":
      return x.median();
    case "stddev":
      return x.stddev();
    case "array_agg":
      return x.listAgg();
    case "length":
      return x.str.length();
    case "upper":
      return x.str.upper();
    case "lower":
      return x.str.lower();
    case "trim":
      return x.str.strip();
    case "abs":
      return x.abs();
    case "round":
      return x.round();
    case "sqrt":
      return x.sqrt();
    case "image_width":
      return x.image.width();
    case "image_height":
      return x.image.height();
    default:
      throw new Error(`Unsupported SQL function: ${name}`);
  }
}
function expression(node: SqlNode): Expr {
  switch (node.type) {
    case "ref":
      if (node.table) throw new Error("Use unqualified column names in SQL");
      return col(node.name);
    case "null":
      return lit(null);
    case "integer":
    case "numeric":
    case "string":
    case "boolean":
      return lit(node.value);
    case "call":
      return call(node);
    case "unary": {
      const x = expression(node.operand);
      switch (node.op) {
        case "NOT":
          return x.not();
        case "IS NULL":
          return x.isNull();
        case "IS NOT NULL":
          return x.notNull();
        case "-":
          return x.mul(-1);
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
    case "binary": {
      const x = expression(node.left),
        y = expression(node.right);
      switch (node.op) {
        case "+":
        case "||":
          return x.add(y);
        case "-":
          return x.sub(y);
        case "*":
          return x.mul(y);
        case "/":
          return x.div(y);
        case "%":
          return x.mod(y);
        case "=":
          return x.eq(y);
        case "!=":
          return x.ne(y);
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
    case "ternary": {
      const between = expression(node.value).between(
        expression(node.lo),
        expression(node.hi),
      );
      return node.op === "BETWEEN" ? between : between.not();
    }
    case "case": {
      let result: Expr = node.else ? expression(node.else) : lit(null);
      for (const w of [...node.whens].reverse()) {
        const condition = node.value
          ? expression(node.value).eq(expression(w.when))
          : expression(w.when);
        result = when(condition.fillNull(false), expression(w.value)).otherwise(
          result,
        );
      }
      return result;
    }
  }
  throw new Error(`Unsupported SQL expression: ${node.type}`);
}
function numberLiteral(node: SqlNode) {
  if (node.type !== "integer")
    throw new Error("Expected an integer literal for LIMIT or OFFSET");
  return node.value;
}
function query(
  node: SelectStatement,
  tables: Record<string, DataFrame>,
): DataFrame {
  if (node.type === "union" || node.type === "union all") {
    const a = query(node.left, tables),
      b = query(node.right, tables);
    return node.type === "union" ? a.union(b) : a.unionAll(b);
  }
  if (
    node.type !== "select" ||
    node.for ||
    node.skip ||
    node.having ||
    Array.isArray(node.distinct)
  )
    throw new Error("Expected a supported SELECT statement");
  let frame = fromRows([{}]);
  for (const [i, source] of (node.from ?? []).entries()) {
    if (
      source.type !== "table" ||
      source.name.schema ||
      source.name.columnNames ||
      source.lateral
    )
      throw new Error("Expected a registered table");
    const name = source.name.name;
    if (!Object.hasOwn(tables, name)) throw new Error(`Unknown table: ${name}`);
    const next = tables[name],
      join = source.join;
    if (i === 0) frame = next;
    else if (!join || join.type === "CROSS JOIN") frame = frame.crossJoin(next);
    else {
      if (!join.using || join.on)
        throw new Error("Use JOIN ... USING (key) for SQL joins");
      const how = (
        {
          "INNER JOIN": "inner",
          "LEFT JOIN": "left",
          "RIGHT JOIN": "right",
          "FULL JOIN": "outer",
        } as const
      )[join.type];
      frame = frame.join(next, { on: join.using.map((k) => k.name), how });
    }
  }
  if (node.where) frame = frame.filter(expression(node.where));
  const fields = (node.columns ?? []).map(({ expr, alias }) => {
    const value = expression(expr);
    return alias ? value.alias(alias.name) : value;
  });
  if (node.groupBy?.length) {
    const groups = node.groupBy.map((k) => {
      if (k.type !== "ref") throw new Error("Expected a column in GROUP BY");
      return k.name;
    });
    const aggs = fields.filter((e) => e.scope === "aggregate");
    frame = frame
      .groupBy(groups)
      .agg(aggs)
      .select(fields.map((e) => (e.scope === "aggregate" ? col(e.name) : e)));
  } else frame = frame.select(fields);
  if (node.distinct === "distinct") frame = frame.distinct();
  if (node.orderBy?.length)
    frame = frame.sort(
      node.orderBy.map((o) => expression(o.by)),
      {
        desc: node.orderBy.map((o) => o.order === "DESC"),
        nullsFirst: node.orderBy.map((o) =>
          o.nulls ? o.nulls === "FIRST" : o.order === "DESC",
        ),
      },
    );
  if (node.limit?.offset)
    frame = frame.offset(numberLiteral(node.limit.offset));
  if (node.limit?.limit) frame = frame.limit(numberLiteral(node.limit.limit));
  return frame;
}
export function sql(
  text: string,
  tables: Record<string, DataFrame> = {},
): DataFrame {
  const statements = parse(text);
  const stmt = statements[0];
  if (
    statements.length !== 1 ||
    !(
      stmt?.type === "select" ||
      stmt?.type === "union" ||
      stmt?.type === "union all"
    )
  )
    throw new Error("Expected a single SELECT statement");
  return query(stmt, tables);
}
export function sqlExpr(text: string): Expr {
  const statements = parse("SELECT " + text),
    stmt = statements[0];
  if (
    statements.length !== 1 ||
    stmt?.type !== "select" ||
    stmt.columns?.length !== 1 ||
    stmt.from ||
    stmt.where ||
    stmt.orderBy ||
    stmt.groupBy ||
    stmt.limit ||
    stmt.having ||
    stmt.distinct ||
    stmt.for
  )
    throw new Error("Expected one SQL expression");
  const c = stmt.columns[0],
    e = expression(c.expr);
  return c.alias ? e.alias(c.alias.name) : e;
}
