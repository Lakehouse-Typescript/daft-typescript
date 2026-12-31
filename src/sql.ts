import {
  astVisitor,
  locationOf,
  type Expr as SqlNode,
  type ExprCall,
  type SelectStatement,
  type SelectFromStatement,
  type SelectFromUnion,
  type Statement,
} from "pgsql-ast-parser";
import { type Expr, col, refs } from "./expr.js";
import { aggregatePlan, resolveColumns, selectPlan } from "./plan.js";
import { DataFrame, fromRows } from "./frame.js";
import { joinPlan } from "./joins/hash.js";
import { parseQuery, parseSql, type SqlSource } from "./sql/parse.js";
import { expression, sqlKey, type Bindings } from "./sql/expression.js";

function numberLiteral(node: SqlNode) {
  if (node.type !== "integer") {
    throw new Error("Expected an integer literal for LIMIT or OFFSET");
  }
  return node.value;
}

// SQL pairs outputs by position. Keep the DataFrame methods' name checks
// and let a short preview stop before opening the next source.
function union(left: DataFrame, right: DataFrame, all: boolean) {
  return new DataFrame(
    resolveColumns(
      left.plan,
      "SQL UNION",
      (input, names) => {
        const aligned = resolveColumns(
          right.plan,
          "UNION columns",
          (plan, columns) => {
            if (columns.length !== names.length) {
              throw new Error(
                "UNION branches must have the same number of columns",
              );
            }
            if (columns.every((name, i) => name === names[i])) {
              return plan;
            }
            return selectPlan(
              plan,
              columns.map((name, i) => col(name).alias(names[i])),
            );
          },
          { forwardLimit: true },
        );
        const combined = new DataFrame(input).unionAll(
          new DataFrame({ ...aligned, names }),
        );
        return all
          ? combined.plan
          : combined.distinct(names.map((name) => col(name).apply(sqlKey)))
              .plan;
      },
      { forwardLimit: all },
    ),
  );
}

function isUnion(node: Statement): node is SelectFromUnion {
  return node.type === "union" || node.type === "union all";
}

// A union may start with a parenthesized left operand. The group encloses
// the entire union only when it starts before that operand.
function grouped(part: SelectStatement, source: SqlSource) {
  const start = locationOf(part).start;
  return isUnion(part)
    ? start < locationOf(part.left).start
    : source.text[start] === "(";
}

function compound(
  node: SelectFromUnion,
  tables: Record<string, DataFrame>,
  source: SqlSource,
  outer?: SelectFromStatement,
): DataFrame {
  // The parser nests ungrouped unions on the right and attaches the final
  // ORDER BY and pagination to the last SELECT. Fold each group left to right.
  function branch(part: SelectStatement) {
    if (
      part.type === "select" &&
      (part.orderBy || part.limit) &&
      !grouped(part, source)
    ) {
      throw new Error(
        "Parenthesize a branch with ORDER BY, LIMIT or OFFSET before UNION",
      );
    }
    return query(part, tables, source);
  }
  let result: DataFrame | undefined;
  while (isUnion(node.right) && !grouped(node.right, source)) {
    result ??= branch(node.left);
    result = union(result, branch(node.right.left), node.type === "union all");
    node = node.right;
  }
  const last = node.right;
  const tail =
    last.type === "select" && !grouped(last, source) ? last : undefined;
  if (tail && source.tails.has(locationOf(tail).start)) {
    if (!grouped(node.left, source) || tail.for || tail.skip) {
      throw new SyntaxError("Syntax error in UNION ordering or pagination");
    }
    // A complete parenthesized union can carry its clauses outside the group.
    if (!result) {
      if (!isUnion(node.left) || outer) {
        throw new SyntaxError("Syntax error in UNION");
      }
      return compound(node.left, tables, source, tail);
    }
  } else {
    result ??= branch(node.left);
    const right = tail
      ? { ...tail, orderBy: undefined, limit: undefined }
      : last;
    result = union(result, branch(right), node.type === "union all");
  }
  return orderCompound(result, tail, outer);
}

function orderCompound(
  result: DataFrame,
  tail?: SelectFromStatement,
  outer?: SelectFromStatement,
) {
  if (!tail && !outer) {
    return result;
  }
  if (
    tail &&
    outer &&
    ((tail.orderBy && outer.orderBy) ||
      (tail.limit?.limit && outer.limit?.limit) ||
      (tail.limit?.offset && outer.limit?.offset))
  ) {
    throw new SyntaxError(
      "Syntax error: repeated UNION ordering or pagination",
    );
  }
  return rankUnion(result, {
    type: "select",
    orderBy: outer?.orderBy ?? tail?.orderBy,
    limit:
      tail?.limit && outer?.limit
        ? { ...tail.limit, ...outer.limit }
        : (tail?.limit ?? outer?.limit),
  });
}

function rankUnion(result: DataFrame, last: SelectFromStatement) {
  if (!last.orderBy?.length) {
    return rank(result, last, []);
  }
  return new DataFrame(
    resolveColumns(result.plan, "UNION ordering", (plan, names) => {
      const keys = orderKeys(
        last,
        names.map((name) => col(name)),
      );
      return rank(new DataFrame(plan), last, keys).plan;
    }),
  );
}

function fromTables(
  node: SelectFromStatement,
  tables: Record<string, DataFrame>,
) {
  let frame = fromRows([{}]);
  for (const [i, source] of (node.from ?? []).entries()) {
    if (
      source.type !== "table" ||
      source.name.schema ||
      source.name.columnNames ||
      source.lateral
    ) {
      throw new Error("Expected a registered table");
    }
    const name = source.name.name;
    if (!Object.hasOwn(tables, name)) {
      throw new Error(`Unknown table: ${name}`);
    }
    const next = tables[name],
      join = source.join;
    if (i === 0) {
      frame = next;
    } else if (!join || join.type === "CROSS JOIN") {
      frame = frame.crossJoin(next);
    } else {
      if (!join.using || join.on) {
        throw new Error("Use JOIN ... USING (key) for SQL joins");
      }
      const how = (
        {
          "INNER JOIN": "inner",
          "LEFT JOIN": "left",
          "RIGHT JOIN": "right",
          "FULL JOIN": "outer",
        } as const
      )[join.type];
      const on = join.using.map((k) => k.name);
      frame = new DataFrame(
        joinPlan(frame.plan, next.plan, { on, how }, sqlKey),
      );
    }
  }
  return frame;
}

function query(
  node: SelectStatement,
  tables: Record<string, DataFrame>,
  source: SqlSource,
): DataFrame {
  if (isUnion(node)) {
    return compound(node, tables, source);
  }
  if (
    node.type !== "select" ||
    node.for ||
    node.skip ||
    Array.isArray(node.distinct)
  ) {
    throw new Error("Expected a supported SELECT statement");
  }
  let frame = fromTables(node, tables);
  if (node.where) {
    frame = frame.filter(expression(node.where));
  }
  const star = node.columns?.some(
    ({ expr }) => expr.type === "ref" && expr.name === "*",
  );
  if (
    star &&
    (node.distinct === "distinct" ||
      node.groupBy?.length ||
      node.orderBy?.some((o) => position(o.by) != null))
  ) {
    return new DataFrame(
      resolveColumns(
        frame.plan,
        "SQL projection",
        (plan, names) => project(new DataFrame(plan), node, names).plan,
      ),
    );
  }
  return project(frame, node);
}

function position(node: SqlNode): number | undefined {
  if (node.type === "integer") {
    return node.value;
  }
  if (node.type === "numeric") {
    throw new RangeError("ORDER BY position must be an integer literal");
  }
  if (node.type === "unary" && (node.op === "+" || node.op === "-")) {
    const index = position(node.operand);
    if (index != null) {
      return node.op === "-" ? -index : index;
    }
  }
}

function orderKeys(
  node: SelectFromStatement,
  fields: Expr[],
  bindings?: Bindings,
) {
  return (node.orderBy ?? []).map(({ by }) => {
    const index = position(by);
    if (index == null) {
      if (bindings) {
        return expression(by, bindings);
      }
      if (
        by.type !== "ref" ||
        by.table ||
        !fields.some((f) => f.name === by.name)
      ) {
        throw new Error("UNION ORDER BY expects an output name or position");
      }
      return col(by.name);
    }
    if (!Number.isSafeInteger(index) || index < 1 || index > fields.length) {
      throw new RangeError(
        `ORDER BY position ${index} is outside the select list`,
      );
    }
    return fields[index - 1];
  });
}

function project(frame: DataFrame, node: SelectFromStatement, star?: string[]) {
  const groups = (node.groupBy ?? []).map((k) => {
    if (k.type !== "ref" || k.table || k.name === "*") {
      throw new Error("Expected a column in GROUP BY");
    }
    return k.name;
  });
  // Compute each reduction once, including calls used only by HAVING or ORDER BY.
  const aggregates = new Map<string, Expr>();
  const reserved = new Set(star);
  astVisitor(() => ({ ref: (ref) => reserved.add(ref.name) })).selection(node);
  for (const c of node.columns ?? []) {
    if (c.alias) {
      reserved.add(c.alias.name);
    }
  }
  let next = 0;
  const aggregate = (call: ExprCall, value: Expr) => {
    const id = JSON.stringify(call, (k, v) =>
      k === "_location" ? undefined : v,
    );
    let agg = aggregates.get(id);
    if (!agg) {
      let name: string;
      do {
        name = "__agg" + next++;
      } while (reserved.has(name));
      agg = value.alias(name);
      aggregates.set(id, agg);
    }
    return col(agg.name).alias(value.name);
  };
  const fields = (node.columns ?? []).flatMap(({ expr, alias }) => {
    if (star && expr.type === "ref" && expr.name === "*" && !expr.table) {
      return star.map((name) => col(name));
    }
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
  const keys = orderKeys(node, fields, { aggregate, aliases: outputs });
  if (groups.length || aggregates.size) {
    const aggs = [...aggregates.values()];
    const available = new Set([...groups, ...aggs.map((a) => a.name)]);
    for (const name of refs([
      ...fields,
      ...keys,
      ...(having ? [having] : []),
    ])) {
      if (!available.has(name)) {
        throw new Error(
          `Column "${name}" must appear in GROUP BY or an aggregate`,
        );
      }
    }
    frame = new DataFrame(
      aggregatePlan(
        frame.plan,
        groups.map((name) => col(name)),
        aggs,
        sqlKey,
      ),
    );
  }
  if (having) {
    frame = frame.filter(having);
  }
  // Keep sort-only inputs available through ranking. Only visible fields define distinctness.
  if (node.distinct === "distinct") {
    frame = frame.distinct(fields.map((f) => f.apply(sqlKey)));
  }
  return rank(frame, node, keys).select(fields);
}

function rank(frame: DataFrame, node: SelectFromStatement, keys: Expr[]) {
  // Repeated LIMIT or OFFSET clauses can leave a parser position here.
  if (node.limit != null && typeof node.limit !== "object") {
    throw new SyntaxError("Expected a single LIMIT and OFFSET per query");
  }
  if (node.orderBy?.length) {
    frame = frame.sort(keys, {
      desc: node.orderBy.map((o) => o.order === "DESC"),
      nullsFirst: node.orderBy.map((o) =>
        o.nulls ? o.nulls === "FIRST" : o.order === "DESC",
      ),
    });
  }
  const offset = node.limit?.offset && numberLiteral(node.limit.offset);
  const limit = node.limit?.limit && numberLiteral(node.limit.limit);
  if (offset != null) {
    frame = frame.offset(offset);
  }
  if (limit != null) {
    frame = frame.limit(limit);
  }
  return frame;
}
export function sql(
  text: string,
  tables: Record<string, DataFrame> = {},
): DataFrame {
  const source = { text, tails: new Set<number>() };
  const statements = parseQuery(source);
  const stmt = statements[0];
  if (
    statements.length !== 1 ||
    !(
      stmt?.type === "select" ||
      stmt?.type === "union" ||
      stmt?.type === "union all"
    )
  ) {
    throw new Error("Expected a single SELECT statement");
  }
  return query(stmt, tables, source);
}
export function sqlExpr(text: string): Expr {
  const statements = parseSql("SELECT " + text),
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
  ) {
    throw new Error("Expected one SQL expression");
  }
  const c = stmt.columns[0],
    e = expression(c.expr);
  return c.alias ? e.alias(c.alias.name) : e;
}
