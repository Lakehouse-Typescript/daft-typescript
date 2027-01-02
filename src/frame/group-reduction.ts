import { type Plan, resolveColumns, aggregatePlan } from "../plan.js";
import { col, exprs, type Expr, type Selection } from "../expr.js";
import type { Reduction } from "../aggregate.js";
import { groupPlan } from "../relational.js";

export function columnReduction(
  parent: Plan,
  keys: Expr[],
  op: Reduction,
  items: Selection[],
): Plan {
  const columns = exprs(items);
  const build = (input: Plan, selected: Expr[]) => {
    const aggs = selected.map((e) => e.reduce(op));
    return keys.length
      ? groupPlan(input, keys, aggs)
      : aggregatePlan(input, [], aggs);
  };
  if (columns.length) {
    return build(parent, columns);
  }
  const all = (names: string[]) =>
    names.filter((n) => !keys.some((k) => k.name === n)).map((n) => col(n));
  return resolveColumns(parent, op + " [all values]", (input, names) =>
    build(input, all(names)),
  );
}
