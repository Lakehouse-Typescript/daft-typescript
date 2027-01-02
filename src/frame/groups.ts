import { countRows, type Expr, type Selection } from "../expr.js";
import type { Reduction } from "../aggregate.js";
import { groupPlan } from "../relational.js";
import type { DataFrame } from "../frame.js";
import type { Plan } from "../plan.js";
import { columnReduction } from "./group-reduction.js";

export class GroupedOperations {
  constructor(
    private readonly plan: Plan,
    private readonly keys: Expr[],
    private readonly frame: (plan: Plan) => DataFrame,
  ) {}
  agg(...items: (Expr | readonly Expr[])[]) {
    return this.frame(groupPlan(this.plan, this.keys, items.flat()));
  }
  private reduceColumns(op: Reduction, items: Selection[]) {
    return this.frame(columnReduction(this.plan, this.keys, op, items));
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
