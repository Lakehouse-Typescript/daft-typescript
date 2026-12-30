import {
  parse,
  parseWithComments,
  astVisitor,
  locationOf,
} from "pgsql-ast-parser";

// The parser puts || at the same precedence as + and -. Reparse mixed
// expressions using its lower-precedence | token, then restore ||. Only
// operator positions change, keeping literal digits and UNION offsets intact.
function parseConcatenation(text: string, locationTracking: boolean) {
  const { ast, comments } = parseWithComments(text, { locationTracking: true });
  if (ast.length !== 1) {
    return ast;
  }
  const chars = text.split("");
  for (const comment of comments) {
    const { start, end } = locationOf(comment);
    chars.fill(" ", start, end);
  }
  const clean = chars.join("");
  let changed = false;
  astVisitor((v) => ({
    binary(node) {
      if (node.op === "|") {
        throw new Error("Unsupported SQL operator: |");
      }
      if (node.op === "||") {
        const at = clean.indexOf("||", locationOf(node.left).end);
        if (at < 0 || at >= locationOf(node.right).start) {
          throw new SyntaxError("Expected SQL concatenation operator");
        }
        chars[at + 1] = " ";
        changed = true;
      }
      v.super().binary(node);
    },
  })).statement(ast[0]);
  if (!changed) {
    return ast;
  }
  const statements = parse(chars.join(""), { locationTracking });
  astVisitor((v) => ({
    binary(node) {
      if (node.op === "|") {
        node.op = "||";
      }
      v.super().binary(node);
    },
  })).statement(statements[0]);
  return statements;
}

// The parser converts integer tokens to Number. Keep their original digits on
// the parsed node so aggregate identity and literal evaluation agree.
export function parseSql(text: string, trackLocations = false) {
  const wide = /\d{16}/.test(text);
  const locationTracking = trackLocations || wide;
  const statements =
    text.includes("||") && /[+-]/.test(text)
      ? parseConcatenation(text, locationTracking)
      : parse(text, { locationTracking });
  if (wide && statements.length === 1) {
    astVisitor(() => ({
      constant(node) {
        if (node.type !== "integer" || Number.isSafeInteger(node.value)) {
          return;
        }
        const { start, end } = locationOf(node);
        Object.assign(node, { digits: text.slice(start, end) });
      },
    })).statement(statements[0]);
  }
  return statements;
}

export interface SqlSource {
  text: string;
  tails: Set<number>;
}

// The grammar needs a SELECT to hold the clauses after a closed group.
// Only mark parser-reported clause boundaries. These extra SELECTs carry
// syntax in the tree and never contribute rows or columns.
export function parseQuery(source: SqlSource) {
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
      ) {
        throw error;
      }
      const at = token.offset;
      source.tails.add(at + prefix.length);
      source.text = source.text.slice(0, at) + carrier + source.text.slice(at);
      previous = at + carrier.length;
    }
  }
}
