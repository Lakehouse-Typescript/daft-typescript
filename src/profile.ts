import {
  compare,
  FieldInference,
  key,
  type Context,
  type DType,
} from "./core.js";
import { batches, type Plan } from "./plan.js";

const scalars = new Set<DType>([
  "bool",
  "int",
  "float",
  "bigint",
  "string",
  "timestamp",
]);

class Summary extends FieldInference {
  private count = 0;
  private nulls = 0;
  private min: unknown = null;
  private max: unknown = null;
  private distinct?: Set<string>;

  override add(value: unknown) {
    super.add(value);
    if (value == null) {
      this.nulls++;
      return;
    }
    this.count++;
    if (!scalars.has(this.type)) {
      // Once the column becomes mixed its scalar statistics are unnecessary.
      this.distinct = undefined;
      this.min = this.max = null;
      return;
    }
    (this.distinct ??= new Set()).add(key(value));
    if (this.min == null || compare(value, this.min) < 0) {
      this.min = value;
    }
    if (this.max == null || compare(value, this.max) > 0) {
      this.max = value;
    }
  }

  row() {
    return {
      column: this.name,
      type: this.type,
      min: this.min,
      max: this.max,
      count: this.count,
      count_nulls: this.nulls,
      count_distinct: this.distinct?.size ?? null,
    };
  }
}

export async function inspectFields(plan: Plan, ctx: Context, summary = false) {
  let fields: FieldInference[] | undefined;
  for await (const batch of plan.run({ ...ctx, projection: undefined })) {
    ctx.signal?.throwIfAborted();
    fields ??= batch.names.map((name) =>
      summary ? new Summary(name) : new FieldInference(name),
    );
    for (const row of batch.rows) {
      for (const field of fields) {
        field.add(row[field.name]);
      }
    }
  }
  return fields ?? [];
}

export function profilePlan(parent: Plan, summary: boolean): Plan {
  const names = summary
    ? ["column", "type", "min", "max", "count", "count_nulls", "count_distinct"]
    : ["column_name", "type"];
  return {
    label: summary ? "Summarize" : "Describe",
    names,
    parents: [parent],
    async *run(ctx) {
      const fields = await inspectFields(parent, ctx, summary);
      const rows = fields.map((f) =>
        f instanceof Summary ? f.row() : { column_name: f.name, type: f.type },
      );
      yield* batches(rows, ctx, names);
    },
  };
}
