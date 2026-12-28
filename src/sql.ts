import {
  parse,
  astVisitor,
  type Expr as SqlNode,
  type ExprCall,
  type SelectStatement,
  type SelectFromStatement,
} from "pgsql-ast-parser";
import { Expr, col, lit, coalesce, countRows, refs, when } from "./expr.js";
import { resolveColumns } from "./plan.js";
import { DataFrame, fromRows } from "./frame.js";

interface Bindings {
  aggregate: (node: ExprCall, value: Expr) => Expr;
  aliases?: Map<string, Expr>;
}

const reductions = new Map<string, (x: Expr, distinct: boolean) => Expr>([
  [
    "count",
    (x, distinct) =>
      distinct ? x.countDistinct() : x.name === "*" ? countRows() : x.count(),
  ],
  ["sum", (x) => x.sum()],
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
  )
    throw new Error(`Unsupported SQL modifiers for ${name}`);
  const reduce = reductions.get(name);
  if (reduce) {
    if (node.args.length !== 1)
      throw new Error(`Expected one argument to ${name}`);
    // Aggregate arguments refer to the input, even when an output alias shares a name.
    const value = reduce(
      expression(node.args[0]),
      node.distinct === "distinct",
    );
    return bindings?.aggregate(node, value) ?? value;
  }
  const args = node.args.map((arg) => expression(arg, bindings));
  if (name === "coalesce" && args.length) return coalesce(...args);
  if (args.length !== 1) throw new Error(`Expected one argument to ${name}`);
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
function expression(node: SqlNode, bindings?: Bindings): Expr {
  const compile = (child: SqlNode) => expression(child, bindings);
  switch (node.type) {
    case "ref":
      if (node.table) throw new Error("Use unqualified column names in SQL");
      return bindings?.aliases?.get(node.name) ?? col(node.name);
    case "null":
      return lit(null);
    case "integer":
    case "numeric":
    case "string":
    case "boolean":
      return lit(node.value);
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
      const x = compile(node.left),
        y = compile(node.right);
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
          ? compile(node.value).eq(compile(w.when))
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
  const star = node.columns?.some(
    ({ expr }) => expr.type === "ref" && expr.name === "*",
  );
  if (
    star &&
    (node.groupBy?.length || node.orderBy?.some((o) => position(o.by) != null))
  )
    return new DataFrame(
      resolveColumns(
        frame.plan,
        "SQL projection",
        (plan, names) => project(new DataFrame(plan), node, names).plan,
      ),
    );
  return project(frame, node);
}

function position(node: SqlNode): number | undefined {
  if (node.type === "integer") return node.value;
  if (node.type === "numeric")
    throw new RangeError("ORDER BY position must be an integer literal");
  if (node.type === "unary" && (node.op === "+" || node.op === "-")) {
    const index = position(node.operand);
    if (index != null) return node.op === "-" ? -index : index;
  }
}

function project(frame: DataFrame, node: SelectFromStatement, star?: string[]) {
  const groups = (node.groupBy ?? []).map((k) => {
    if (k.type !== "ref" || k.table || k.name === "*")
      throw new Error("Expected a column in GROUP BY");
    return k.name;
  });
  // Compute each reduction once, including calls used only by HAVING or ORDER BY.
  const aggregates = new Map<string, Expr>();
  const reserved = new Set(star);
  astVisitor(() => ({ ref: (ref) => reserved.add(ref.name) })).selection(node);
  for (const c of node.columns ?? []) if (c.alias) reserved.add(c.alias.name);
  let next = 0;
  const aggregate = (call: ExprCall, value: Expr) => {
    const id = JSON.stringify(call);
    let agg = aggregates.get(id);
    if (!agg) {
      let name: string;
      do name = "__agg" + next++;
      while (reserved.has(name));
      agg = value.alias(name);
      aggregates.set(id, agg);
    }
    return col(agg.name).alias(value.name);
  };
  const fields = (node.columns ?? []).flatMap(({ expr, alias }) => {
    if (star && expr.type === "ref" && expr.name === "*" && !expr.table)
      return star.map((name) => col(name));
    const value = expression(expr, { aggregate });
    return [alias ? value.alias(alias.name) : value];
  });
  // ORDER BY sees all output names. HAVING resolves group keys first.
  const outputs = new Map(fields.map((field) => [field.name, field]));
  const having = node.having
    ? expression(node.having, {
        aggregate,
        aliases: new Map(
          [...outputs].filter(([name]) => !groups.includes(name)),
        ),
      })
    : undefined;
  const keys = (node.orderBy ?? []).map(({ by }) => {
    const index = position(by);
    if (index == null) return expression(by, { aggregate, aliases: outputs });
    if (!Number.isSafeInteger(index) || index < 1 || index > fields.length)
      throw new RangeError(
        `ORDER BY position ${index} is outside the select list`,
      );
    return fields[index - 1];
  });
  if (groups.length || aggregates.size) {
    const aggs = [...aggregates.values()];
    const available = new Set([...groups, ...aggs.map((a) => a.name)]);
    for (const name of refs([...fields, ...keys, ...(having ? [having] : [])]))
      if (!available.has(name))
        throw new Error(
          `Column "${name}" must appear in GROUP BY or an aggregate`,
        );
    frame = groups.length ? frame.groupBy(groups).agg(aggs) : frame.agg(aggs);
  }
  if (having) frame = frame.filter(having);
  // Keep sort-only inputs available through ranking. Only visible fields define distinctness.
  if (node.distinct === "distinct")
    frame = fields.some((f) => f.name === "*")
      ? frame.distinct()
      : frame.distinct(fields);
  if (node.orderBy?.length)
    frame = frame.sort(keys, {
      desc: node.orderBy.map((o) => o.order === "DESC"),
      nullsFirst: node.orderBy.map((o) =>
        o.nulls ? o.nulls === "FIRST" : o.order === "DESC",
      ),
    });
  if (node.limit?.offset)
    frame = frame.offset(numberLiteral(node.limit.offset));
  if (node.limit?.limit) frame = frame.limit(numberLiteral(node.limit.limit));
  return frame.select(fields);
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
