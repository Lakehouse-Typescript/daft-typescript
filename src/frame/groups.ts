import { type Plan, resolveColumns, aggregatePlan } from "../plan.js";
import { col, countRows, exprs, type Expr, type Selection } from "../expr.js";
import type { Reduction } from "../aggregate.js";
import { groupPlan } from "../relational.js";
import { DataFrame } from "../frame.js";

export function columnReduction(
  parent: Plan,
  keys: Expr[],
  op: Reduction,
  items: Selection[],
): DataFrame {
  const columns = exprs(items);
  const build = (input: Plan, selected: Expr[]) => {
    const aggs = selected.map((e) => e.reduce(op));
    return keys.length
      ? groupPlan(input, keys, aggs)
      : aggregatePlan(input, [], aggs);
  };
  if (columns.length) {
    return new DataFrame(build(parent, columns));
  }
  const all = (names: string[]) =>
    names.filter((n) => !keys.some((k) => k.name === n)).map((n) => col(n));
  return new DataFrame(
    resolveColumns(parent, op + " [all values]", (input, names) =>
      build(input, all(names)),
    ),
  );
}
export class GroupedDataFrame {
  constructor(
    private frame: DataFrame,
    private keys: Expr[],
  ) {}
  agg(...items: (Expr | readonly Expr[])[]) {
    return new DataFrame(groupPlan(this.frame.plan, this.keys, items.flat()));
  }
  private reduceColumns(op: Reduction, items: Selection[]) {
    return columnReduction(this.frame.plan, this.keys, op, items);
  }
  count(...items: Selection[]) {
    return this.reduceColumns("count", items);
  }
  countRows() {
    return this.agg(countRows());
  }
  sum(...items: Selection[]) {
    return this.reduceColumns("sum", items);
  }
  mean(...items: Selection[]) {
    return this.reduceColumns("mean", items);
  }
  min(...items: Selection[]) {
    return this.reduceColumns("min", items);
  }
  max(...items: Selection[]) {
    return this.reduceColumns("max", items);
  }
}
