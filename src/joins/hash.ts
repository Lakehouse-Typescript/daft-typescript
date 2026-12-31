import {
  key,
  lookupKey,
  type Context,
  type LookupKey,
  type Row,
} from "../core.js";
import { Batch, exprs, refs, rowKeys, type Selection } from "../expr.js";
import { schemaNames, type Plan } from "../plan.js";
import { joinLayout } from "./layout.js";

export type JoinType =
  "inner" | "left" | "right" | "outer" | "full" | "anti" | "semi" | "cross";
export interface JoinOptions {
  on?: Selection;
  leftOn?: Selection;
  rightOn?: Selection;
  how?: JoinType;
  prefix?: string;
  suffix?: string;
  nullEqualsNull?: boolean;
}
type NormalizeKey = (value: unknown) => unknown;
function joinKeys(options: JoinOptions, normalizeKey?: NormalizeKey) {
  const { on, leftOn, rightOn, how = "inner" } = options;
  if (
    ![
      "inner",
      "left",
      "right",
      "outer",
      "full",
      "anti",
      "semi",
      "cross",
    ].includes(how)
  ) {
    throw new Error(`Unknown join type: ${how}`);
  }
  if (on != null && (leftOn != null || rightOn != null)) {
    throw new Error("Specify on or leftOn and rightOn");
  }
  const lk = rowKeys(exprs([on ?? leftOn ?? []])),
    rk = rowKeys(exprs([on ?? rightOn ?? []]));
  if (lk.length !== rk.length || (how === "cross") !== (lk.length === 0)) {
    throw new Error(
      "Equijoins require matching key counts. Cross joins take no keys.",
    );
  }
  // Only direct references guarantee that the two source columns agree.
  // An alias can name an unrelated field and a transform can hide differences.
  const same = new Set<string>();
  for (let i = 0; i < lk.length; i++) {
    const name = lk[i].sourceColumn;
    if (name && name === rk[i].sourceColumn) {
      same.add(name);
    }
  }
  // SQL USING normalizes numeric keys for matching only.
  const normalize = (keys: typeof lk) =>
    normalizeKey ? keys.map((e) => e.apply(normalizeKey)) : keys;
  return { lk: normalize(lk), rk: normalize(rk), how, same };
}
function joinKey(values: unknown[][], i: number, nullEqualsNull = false) {
  if (values.length === 1) {
    const value = values[0][i];
    return value == null && !nullEqualsNull ? null : lookupKey(value);
  }
  const parts = values.map((v) => v[i]);
  return !nullEqualsNull && parts.some((v) => v == null) ? null : key(parts);
}
export function joinPlan(
  left: Plan,
  right: Plan,
  options: JoinOptions,
  normalizeKey?: NormalizeKey,
): Plan {
  const { lk, rk, how, same } = joinKeys(options, normalizeKey);
  const leftOnly = how === "semi" || how === "anti",
    keepRight = how === "right" || how === "outer" || how === "full";
  const layout = (ln: string[], rn: string[]) =>
    joinLayout(ln, leftOnly ? [] : rn, same, options, keepRight);
  async function buildIndex(ctx: Context) {
    const index = new Map<LookupKey, number[]>();
    const rows: Row[] = [];
    let names = right.names ?? [];
    // Semi and anti joins only need membership. Share a single marker across keys.
    const present: number[] = [];
    for await (const batch of right.run(ctx)) {
      names = batch.names;
      const keys = await batch.vectors(rk);
      for (let i = 0; i < batch.length; i++) {
        const k = joinKey(keys, i, options.nullEqualsNull);
        if (k == null) {
          if (keepRight) {
            rows.push(batch.rows[i]);
          }
        } else if (leftOnly) {
          index.set(k, present);
        } else {
          const id = rows.length;
          rows.push(batch.rows[i]);
          const hits = index.get(k);
          if (hits) {
            hits.push(id);
          } else {
            index.set(k, [id]);
          }
        }
      }
    }
    return { rows, names, index };
  }
  const known =
    left.names && (leftOnly || right.names)
      ? layout(left.names, right.names ?? [])
      : undefined;
  return {
    label: `Join ${how} [${lk.map((e) => e.name).join(", ")}]`,
    parents: [left, right],
    names: known?.names,
    async *run(ctx) {
      if (ctx.schemaOnly) {
        const ln = await schemaNames(left, ctx);
        const rn = leftOnly ? [] : await schemaNames(right, ctx);
        yield new Batch(layout(ln, rn).names, [], ctx);
        return;
      }
      const output = known?.select(ctx.projection);
      const r = await buildIndex({
        ...ctx,
        projection: leftOnly ? refs(rk) : output?.needed("right", refs(rk)),
      });
      const matched = new Set<number>();
      // An empty file listing can finish before it yields a schema.
      let current = output ?? layout(left.names ?? [], r.names).select();
      function* matches(batch: Batch, keys: unknown[][]) {
        const read = batch.rowReader();
        for (let i = 0; i < batch.length; i++) {
          const k = joinKey(keys, i, options.nullEqualsNull);
          const hits = k == null ? undefined : r.index.get(k);
          if (leftOnly) {
            if ((how === "semi") === Boolean(hits)) {
              yield current.combine(read(i));
            }
          } else if (hits) {
            const row = read(i);
            for (const j of hits) {
              if (keepRight) {
                matched.add(j);
              }
              yield current.combine(row, r.rows[j]);
            }
          } else if (how === "left" || how === "outer" || how === "full") {
            yield current.combine(read(i));
          }
        }
      }
      let buffer: Row[] = [],
        sent = false;
      const input = { ...ctx, projection: output?.needed("left", refs(lk)) };
      for await (const batch of left.run(input)) {
        if (!output) {
          current = layout(batch.names, r.names).select(ctx.projection);
        }
        for (const row of matches(batch, await batch.vectors(lk))) {
          buffer.push(row);
          if (buffer.length === ctx.batchSize) {
            yield new Batch(current.names, buffer, ctx);
            buffer = [];
            sent = true;
          }
        }
      }
      if (keepRight) {
        for (let j = 0; j < r.rows.length; j++) {
          if (!matched.has(j)) {
            buffer.push(current.combine(undefined, r.rows[j]));
          }
          if (buffer.length === ctx.batchSize) {
            yield new Batch(current.names, buffer, ctx);
            buffer = [];
            sent = true;
          }
        }
      }
      if (buffer.length || !sent) {
        yield new Batch(current.names, buffer, ctx);
      }
    },
  };
}
