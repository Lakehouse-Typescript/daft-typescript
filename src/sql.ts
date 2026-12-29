import {
  parse,
  parseWithComments,
  astVisitor,
  locationOf,
  type Expr as SqlNode,
  type ExprCall,
  type SelectStatement,
  type SelectFromStatement,
  type SelectFromUnion,
  type Statement,
} from "pgsql-ast-parser";
import {
  Expr,
  arithmetic,
  col,
  lit,
  countRows,
  reduction,
  refs,
  scopeOf,
  when,
} from "./expr.js";
import { SqlSum } from "./aggregate.js";
import { aggregatePlan, resolveColumns, selectPlan } from "./plan.js";
import { DataFrame, fromRows } from "./frame.js";
import { equal, numberValue } from "./core.js";

// The parser puts || at the same precedence as + and -. Reparse mixed
// expressions using its lower-precedence | token, then restore ||. Only
// operator positions change, keeping literal digits and UNION offsets intact.
function parseConcatenation(text: string, locationTracking: boolean) {
  const { ast, comments } = parseWithComments(text, { locationTracking: true });
  if (ast.length !== 1) return ast;
  const chars = text.split("");
  for (const comment of comments) {
    const { start, end } = locationOf(comment);
    chars.fill(" ", start, end);
  }
  const clean = chars.join("");
  let changed = false;
  astVisitor((v) => ({
    binary(node) {
      if (node.op === "|") throw new Error("Unsupported SQL operator: |");
      if (node.op === "||") {
        const at = clean.indexOf("||", locationOf(node.left).end);
        if (at < 0 || at >= locationOf(node.right).start)
          throw new SyntaxError("Expected SQL concatenation operator");
        chars[at + 1] = " ";
        changed = true;
      }
      v.super().binary(node);
    },
  })).statement(ast[0]);
  if (!changed) return ast;
  const statements = parse(chars.join(""), { locationTracking });
  astVisitor((v) => ({
    binary(node) {
      if (node.op === "|") node.op = "||";
      v.super().binary(node);
    },
  })).statement(statements[0]);
  return statements;
}

// The parser converts integer tokens to Number. Keep their original digits on
// the parsed node so aggregate identity and literal evaluation agree.
function parseSql(text: string, trackLocations = false) {
  const wide = /\d{16}/.test(text);
  const locationTracking = trackLocations || wide;
  const statements =
    text.includes("||") && /[+-]/.test(text)
      ? parseConcatenation(text, locationTracking)
      : parse(text, { locationTracking });
  if (wide && statements.length === 1) {
    astVisitor(() => ({
      constant(node) {
        if (node.type !== "integer" || Number.isSafeInteger(node.value)) return;
        const { start, end } = locationOf(node);
        Object.assign(node, { digits: text.slice(start, end) });
      },
    })).statement(statements[0]);
  }
  return statements;
}

function sqlEqual(a: unknown, b: unknown): boolean {
  // Mixed relational comparisons use the exact value represented by each
  // operand, including integral doubles beyond Number.MAX_SAFE_INTEGER.
  if (
    (typeof a === "bigint" && typeof b === "number") ||
    (typeof b === "bigint" && typeof a === "number")
  )
    return a <= b && a >= b;
  return equal(a, b);
}

// Use the number key only when it represents this exact integer. Adjacent
// bigints can otherwise round to the same double beyond the safe range.
function sqlKey(value: unknown) {
  if (typeof value !== "bigint") return value;
  const numeric = Number(value);
  return sqlEqual(value, numeric) ? numeric : value;
}

function sqlFloat(value: unknown) {
  if (typeof value !== "bigint") return numberValue(value);
  const n = Number(value);
  if (!Number.isFinite(n) || BigInt(n) !== value)
    throw new RangeError(
      "SQL cannot represent this bigint exactly as a floating-point number",
    );
  return n;
}

function fractional(value: unknown) {
  return Number.isFinite(value) && !Number.isInteger(value);
}

function sqlConcat(a: unknown, b: unknown) {
  if (Array.isArray(a) && Array.isArray(b)) return [...a, ...b];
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
  if (scalar(a) && scalar(b)) return String(a) + String(b);
  throw new TypeError("SQL || expects scalars, two lists or two binary values");
}

function sqlArithmetic(
  a: unknown,
  b: unknown,
  op: "+" | "-" | "*" | "/" | "%",
) {
  if (typeof a === "bigint" && typeof b === "number" && Number.isSafeInteger(b))
    return arithmetic(a, BigInt(b), op);
  if (typeof b === "bigint" && typeof a === "number" && Number.isSafeInteger(a))
    return arithmetic(BigInt(a), b, op);
  if (
    (typeof a === "bigint" && fractional(b)) ||
    (typeof b === "bigint" && fractional(a))
  )
    return arithmetic(sqlFloat(a), sqlFloat(b), op);
  const result = arithmetic(a, b, op);
  // Recompute overflow from the original operands, before rounding loses a bit.
  if (
    (op === "+" || op === "-" || op === "*") &&
    !Number.isSafeInteger(result) &&
    typeof a === "number" &&
    typeof b === "number" &&
    Number.isSafeInteger(a) &&
    Number.isSafeInteger(b)
  )
    return arithmetic(BigInt(a), BigInt(b), op);
  return result;
}

interface Bindings {
  aggregate: (node: ExprCall, value: Expr) => Expr;
  aliases?: Map<string, Expr>;
}

function sqlCoalesce(args: Expr[]) {
  const scope = scopeOf(args);
  return new Expr(args[0].name, refs(args), scope, async (batch) => {
    if (scope === "literal" || scope === "aggregate") {
      for (const arg of args) {
        const [value] = await batch.eval(arg);
        if (value != null) return [value];
      }
      return [null];
    }
    // Evaluate a fallback only on the rows that still need it. The first
    // vector belongs to the batch cache and may feed another expression.
    const output = (await batch.vector(args[0])).slice();
    let missing = output.flatMap((value, i) => (value == null ? [i] : []));
    for (let i = 1; i < args.length && missing.length; i++) {
      const values = await batch.subset(missing).vector(args[i]);
      missing = missing.filter((index, j) => {
        output[index] = values[j];
        return values[j] == null;
      });
    }
    return output;
  });
}

const reductions = new Map<string, (x: Expr, distinct: boolean) => Expr>([
  [
    "count",
    (x, distinct) =>
      distinct
        ? x.apply(sqlKey).countDistinct()
        : x.name === "*"
          ? countRows()
          : x.count(),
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
  if (name === "coalesce" && args.length) return sqlCoalesce(args);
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
      return x.apply((v) => {
        if (typeof v === "bigint") return v < 0n ? -v : v;
        return Math.abs(numberValue(v));
      });
    case "round":
      return x.apply((v) => {
        if (typeof v === "bigint") return v;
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
      if (Number.isSafeInteger(node.value)) return node.value;
      if ("digits" in node && typeof node.digits === "string")
        return BigInt(node.digits);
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
  if (right.type !== "list") return input.zip(compile(right), sqlEqual);
  const constants: unknown[] = [];
  const tests: Expr[] = [];
  for (const item of right.expressions) {
    const value = sqlLiteral(item);
    if (value === undefined) tests.push(input.zip(compile(item), sqlEqual));
    else constants.push(sqlKey(value));
  }
  if (constants.length) tests.push(input.apply(sqlKey).isIn(constants));
  return tests.reduce((a, b) => a.or(b));
}

function expression(node: SqlNode, bindings?: Bindings): Expr {
  const compile = (child: SqlNode) => expression(child, bindings);
  const literal = sqlLiteral(node);
  if (literal !== undefined) return lit(literal);
  switch (node.type) {
    case "ref":
      if (node.table) throw new Error("Use unqualified column names in SQL");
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
    case "binary": {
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
function numberLiteral(node: SqlNode) {
  if (node.type !== "integer")
    throw new Error("Expected an integer literal for LIMIT or OFFSET");
  return node.value;
}

// SQL pairs outputs by position. Keep the DataFrame methods' name checks
// and let a short preview stop before opening the next source.
function union(left: DataFrame, right: DataFrame, all: boolean) {
  return new DataFrame(
    resolveColumns(left.plan, "SQL UNION", (input, names) => {
      const aligned = resolveColumns(
        right.plan,
        "UNION columns",
        (plan, columns) => {
          if (columns.length !== names.length)
            throw new Error(
              "UNION branches must have the same number of columns",
            );
          if (columns.every((name, i) => name === names[i])) return plan;
          return selectPlan(
            plan,
            columns.map((name, i) => col(name).alias(names[i])),
          );
        },
      );
      const combined = new DataFrame(input).unionAll(
        new DataFrame({ ...aligned, names }),
      );
      return all
        ? combined.plan
        : combined.distinct(names.map((name) => col(name).apply(sqlKey))).plan;
    }),
  );
}

function isUnion(node: Statement): node is SelectFromUnion {
  return node.type === "union" || node.type === "union all";
}

interface SqlSource {
  text: string;
  tails: Set<number>;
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
    )
      throw new Error(
        "Parenthesize a branch with ORDER BY, LIMIT or OFFSET before UNION",
      );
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
    if (!grouped(node.left, source) || tail.for || tail.skip)
      throw new SyntaxError("Syntax error in UNION ordering or pagination");
    // A complete parenthesized union can carry its clauses outside the group.
    if (!result) {
      if (!isUnion(node.left) || outer)
        throw new SyntaxError("Syntax error in UNION");
      return compound(node.left, tables, source, tail);
    }
  } else {
    result ??= branch(node.left);
    const right = tail
      ? { ...tail, orderBy: undefined, limit: undefined }
      : last;
    result = union(result, branch(right), node.type === "union all");
  }
  if (!tail && !outer) return result;
  if (
    tail &&
    outer &&
    ((tail.orderBy && outer.orderBy) ||
      (tail.limit?.limit && outer.limit?.limit) ||
      (tail.limit?.offset && outer.limit?.offset))
  )
    throw new SyntaxError(
      "Syntax error: repeated UNION ordering or pagination",
    );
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
  if (!last.orderBy?.length) return rank(result, last, []);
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

// The grammar needs a SELECT to hold the clauses after a closed group.
// Only mark parser-reported clause boundaries. These extra SELECTs carry
// syntax in the tree and never contribute rows or columns.
function parseQuery(source: SqlSource) {
  const hasUnion = /\bunion\b/i.test(source.text);
  const prefix = "UNION ALL ",
    carrier = prefix + "SELECT 1 ";
  let previous = -1;
  for (;;) {
    try {
      return parseSql(source.text, hasUnion);
    } catch (error) {
      const token = (error as { token?: { type: string; offset: number } })
        ?.token;
      if (
        !hasUnion ||
        !token ||
        !Number.isSafeInteger(token.offset) ||
        token.offset <= previous ||
        !["kw_order", "kw_offset", "kw_limit", "kw_fetch"].includes(token.type)
      )
        throw error;
      const at = token.offset;
      source.tails.add(at + prefix.length);
      source.text = source.text.slice(0, at) + carrier + source.text.slice(at);
      previous = at + carrier.length;
    }
  }
}

function query(
  node: SelectStatement,
  tables: Record<string, DataFrame>,
  source: SqlSource,
): DataFrame {
  if (isUnion(node)) return compound(node, tables, source);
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
      frame = frame.join(next, {
        on: join.using.map((k) => col(k.name).apply(sqlKey)),
        how,
      });
    }
  }
  if (node.where) frame = frame.filter(expression(node.where));
  const star = node.columns?.some(
    ({ expr }) => expr.type === "ref" && expr.name === "*",
  );
  if (
    star &&
    (node.distinct === "distinct" ||
      node.groupBy?.length ||
      node.orderBy?.some((o) => position(o.by) != null))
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

function orderKeys(
  node: SelectFromStatement,
  fields: Expr[],
  bindings?: Bindings,
) {
  return (node.orderBy ?? []).map(({ by }) => {
    const index = position(by);
    if (index == null) {
      if (bindings) return expression(by, bindings);
      if (
        by.type !== "ref" ||
        by.table ||
        !fields.some((f) => f.name === by.name)
      )
        throw new Error("UNION ORDER BY expects an output name or position");
      return col(by.name);
    }
    if (!Number.isSafeInteger(index) || index < 1 || index > fields.length)
      throw new RangeError(
        `ORDER BY position ${index} is outside the select list`,
      );
    return fields[index - 1];
  });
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
    const id = JSON.stringify(call, (k, v) =>
      k === "_location" ? undefined : v,
    );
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
  const keys = orderKeys(node, fields, { aggregate, aliases: outputs });
  if (groups.length || aggregates.size) {
    const aggs = [...aggregates.values()];
    const available = new Set([...groups, ...aggs.map((a) => a.name)]);
    for (const name of refs([...fields, ...keys, ...(having ? [having] : [])]))
      if (!available.has(name))
        throw new Error(
          `Column "${name}" must appear in GROUP BY or an aggregate`,
        );
    frame = new DataFrame(
      aggregatePlan(
        frame.plan,
        groups.map((name) => col(name)),
        aggs,
        sqlKey,
      ),
    );
  }
  if (having) frame = frame.filter(having);
  // Keep sort-only inputs available through ranking. Only visible fields define distinctness.
  if (node.distinct === "distinct")
    frame = frame.distinct(fields.map((f) => f.apply(sqlKey)));
  return rank(frame, node, keys).select(fields);
}

function rank(frame: DataFrame, node: SelectFromStatement, keys: Expr[]) {
  // Repeated LIMIT or OFFSET clauses can leave a parser position here.
  if (node.limit != null && typeof node.limit !== "object")
    throw new SyntaxError("Expected a single LIMIT and OFFSET per query");
  if (node.orderBy?.length)
    frame = frame.sort(keys, {
      desc: node.orderBy.map((o) => o.order === "DESC"),
      nullsFirst: node.orderBy.map((o) =>
        o.nulls ? o.nulls === "FIRST" : o.order === "DESC",
      ),
    });
  const offset = node.limit?.offset && numberLiteral(node.limit.offset);
  const limit = node.limit?.limit && numberLiteral(node.limit.limit);
  // Give the sort the page boundary so Top K only retains offset + limit rows.
  if (keys.length && offset && limit && Number.isSafeInteger(offset + limit))
    return frame.limit(offset + limit).offset(offset);
  if (offset != null) frame = frame.offset(offset);
  if (limit != null) frame = frame.limit(limit);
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
  )
    throw new Error("Expected a single SELECT statement");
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
  )
    throw new Error("Expected one SQL expression");
  const c = stmt.columns[0],
    e = expression(c.expr);
  return c.alias ? e.alias(c.alias.name) : e;
}
