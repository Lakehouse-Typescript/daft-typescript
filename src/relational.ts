import {
  compare,
  integer,
  key,
  listValue,
  project,
  requireColumns,
  unique,
  valueAt,
  type Row,
} from "./core.js";
import { Batch, exprs, refs, type Expr, type Selection } from "./expr.js";
import {
  aggregatePlan,
  batches,
  materialize,
  resolveColumns,
  transform,
  type Plan,
} from "./plan.js";
import { Accumulator, type Reduction } from "./aggregate.js";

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
function rowKeys(expressions: Expr[]) {
  if (expressions.some((e) => e.scope === "aggregate" || e.scope === "window"))
    throw new Error("Expected row expressions for keys");
  return expressions;
}
export function joinPlan(left: Plan, right: Plan, options: JoinOptions): Plan {
  const { on, leftOn, rightOn, how = "inner", prefix, suffix } = options;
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
  )
    throw new Error(`Unknown join type: ${how}`);
  if (on != null && (leftOn != null || rightOn != null))
    throw new Error("Specify on or leftOn and rightOn");
  const lk = rowKeys(exprs([on ?? leftOn ?? []])),
    rk = rowKeys(exprs([on ?? rightOn ?? []]));
  if (lk.length !== rk.length || (how === "cross") !== (lk.length === 0))
    throw new Error(
      "Equijoins require matching key counts. Cross joins take no keys.",
    );
  const leftOnly = how === "semi" || how === "anti",
    keepRight = how === "right" || how === "outer" || how === "full";
  const same = new Set(
    lk.filter((e, i) => e.name === rk[i].name).map((e) => e.name),
  );
  function getKey(values: unknown[][], i: number) {
    if (values.length === 1) {
      const value = values[0][i];
      return value == null && !options.nullEqualsNull ? null : key(value);
    }
    const parts = values.map((v) => v[i]);
    return !options.nullEqualsNull && parts.some((v) => v == null)
      ? null
      : key(parts);
  }
  type Output = { name: string; left?: string; right?: string };
  // Resolve collisions against the complete schemas before pruning either side.
  // In a right/full join an unmatched row supplies its own shared key.
  function layout(ln: string[], rn: string[]) {
    const columns: Output[] = ln.map((name) => ({
      name,
      left: name,
      right:
        keepRight && same.has(name) && rn.includes(name) ? name : undefined,
    }));
    if (!leftOnly)
      for (const name of rn) {
        const conflict = ln.includes(name);
        if (conflict && same.has(name)) continue;
        const renamed =
          prefix != null || suffix != null
            ? `${prefix ?? ""}${name}${suffix ?? ""}`
            : "right." + name;
        columns.push({ name: conflict ? renamed : name, right: name });
      }
    return { columns, names: unique(columns.map((c) => c.name)) };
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
      const selected = known && ctx.projection;
      if (selected) requireColumns(known!.names, selected);
      const projected = selected
        ? selected.map((name) => known!.columns.find((c) => c.name === name)!)
        : undefined;
      function needed(side: "left" | "right", keys: Expr[]) {
        if (!projected && !(leftOnly && side === "right")) return;
        const needs = new Set(refs(keys));
        for (const col of projected ?? []) if (col[side]) needs.add(col[side]);
        return [...needs];
      }
      const r = await materialize(right, {
          ...ctx,
          projection: needed("right", rk),
        }),
        rv = await r.vectors(rk);
      const index = new Map<string, number[]>(),
        matched = new Set<number>();
      for (let i = 0; i < r.rows.length; i++) {
        const k = getKey(rv, i);
        if (k == null) continue;
        if (!index.has(k)) index.set(k, []);
        index.get(k)!.push(i);
      }
      // A lazy file listing can finish without yielding even an empty batch.
      const initial = known ?? layout(left.names ?? [], r.names);
      let columns = projected ?? initial.columns;
      let names = selected ?? initial.names;
      const template = (): Row =>
        Object.fromEntries(names.map((n) => [n, null]));
      let shape = template();
      let buffer: Row[] = [],
        sent = false;
      function combine(a: Row | undefined, b: Row | undefined) {
        const out = { ...shape };
        for (const c of columns) {
          if (a && c.left) out[c.name] = valueAt(a, c.left);
          else if (b && c.right) out[c.name] = valueAt(b, c.right);
        }
        return out;
      }
      for await (const batch of left.run({
        ...ctx,
        projection: needed("left", lk),
      })) {
        if (!known) {
          ({ columns, names } = layout(batch.names, r.names));
          shape = template();
        }
        const lv = await batch.vectors(lk);
        for (let i = 0; i < batch.rows.length; i++) {
          const k = getKey(lv, i),
            hits = k == null ? undefined : index.get(k);
          if (leftOnly) {
            if ((how === "semi") === Boolean(hits))
              buffer.push(
                projected ? combine(batch.rows[i], undefined) : batch.rows[i],
              );
          } else if (hits) {
            for (const j of hits) {
              if (keepRight) matched.add(j);
              buffer.push(combine(batch.rows[i], r.rows[j]));
              if (buffer.length >= ctx.batchSize) {
                yield new Batch(names, buffer, ctx);
                buffer = [];
                sent = true;
              }
            }
          } else if (how === "left" || how === "outer" || how === "full")
            buffer.push(combine(batch.rows[i], undefined));
          if (buffer.length >= ctx.batchSize) {
            yield new Batch(names, buffer, ctx);
            buffer = [];
            sent = true;
          }
        }
      }
      if (keepRight)
        for (let j = 0; j < r.rows.length; j++) {
          if (!matched.has(j)) buffer.push(combine(undefined, r.rows[j]));
          if (buffer.length >= ctx.batchSize) {
            yield new Batch(names, buffer, ctx);
            buffer = [];
            sent = true;
          }
        }
      if (buffer.length || !sent) yield new Batch(names, buffer, ctx);
    },
  };
}
export async function partition(b: Batch, keys: Expr[]) {
  const columns = await b.vectors(rowKeys(keys));
  const groups = new Map<string, { fields: Row; indices: number[] }>();
  for (let i = 0; i < b.rows.length; i++) {
    const values = columns.map((c) => c[i]),
      k = key(values);
    if (!groups.has(k))
      groups.set(k, {
        fields: Object.fromEntries(keys.map((e, j) => [e.name, values[j]])),
        indices: [],
      });
    groups.get(k)!.indices.push(i);
  }
  return groups.values();
}
export function groupPlan(plan: Plan, keys: Expr[], aggs: Expr[]): Plan {
  if (!keys.length) throw new Error("Expected group keys");
  if (aggs.some((e) => e.scope !== "aggregate"))
    throw new Error("Expected aggregate expressions");
  rowKeys(keys);
  if (aggs.every((e) => e.reducer)) return aggregatePlan(plan, keys, aggs);
  const names = unique([...keys, ...aggs].map((e) => e.name));
  return transform(
    plan,
    `GroupBy [${keys.map((e) => e.name).join(", ")}] Aggregate [${aggs.map((e) => e.name).join(", ")}]`,
    async (b, ctx) => {
      const rows: Row[] = [];
      for (const { fields, indices } of await partition(b, keys)) {
        const group = b.subset(indices);
        const results = await Promise.all(aggs.map((a) => group.eval(a)));
        rows.push({
          ...fields,
          ...Object.fromEntries(aggs.map((a, i) => [a.name, results[i][0]])),
        });
      }
      return new Batch(names, rows, ctx);
    },
    { global: true },
  );
}

export interface ExplodeOptions {
  indexColumn?: string;
  ignoreEmptyAndNull?: boolean;
}
export function explodePlan(
  parent: Plan,
  names: string[],
  options: ExplodeOptions,
): Plan {
  if (!names.length) throw new Error("Expected a list column");
  unique(names);
  const { indexColumn, ignoreEmptyAndNull } = options;
  return {
    label: `Explode [${names.join(", ")}]`,
    parents: [parent],
    async *run(ctx) {
      for await (const batch of parent.run({ ...ctx, projection: undefined })) {
        requireColumns(batch.names, names);
        const output = unique([
          ...batch.names,
          ...(indexColumn ? [indexColumn] : []),
        ]);
        function* rows() {
          for (const row of batch.rows) {
            const lists = names.map((n) =>
              row[n] == null ? [] : listValue(row[n]),
            );
            const n = lists[0].length;
            if (lists.some((v) => v.length !== n))
              throw new Error("Exploded columns must have matching lengths");
            for (let i = 0; i < (n || Number(!ignoreEmptyAndNull)); i++) {
              const fields = Object.fromEntries(
                names.map((name, j) => [name, lists[j][i] ?? null]),
              );
              yield {
                ...row,
                ...fields,
                ...(indexColumn ? { [indexColumn]: n ? i : null } : {}),
              };
            }
          }
        }
        yield* batches(rows(), ctx, output);
      }
    },
  };
}
export type PivotLabel =
  string | { readonly value: unknown; readonly name: string };

function pivotText(value: unknown, id: string) {
  // A struct may have a null prototype or a field named toString.
  if (
    value &&
    typeof value === "object" &&
    typeof value.toString !== "function"
  )
    return id;
  return String(value);
}

function pivotNames(groups: string[], labels: Map<string, string>) {
  // Reserve original names so a suffix for "null" never takes a real "null_1".
  const reserved = new Set(labels.values());
  const used = new Set(groups);
  const next = new Map<string, number>();
  return Array.from(labels, ([id, label]) => {
    const base = label || "empty";
    let name = base;
    if (used.has(name) || (!label && reserved.has(name))) {
      let suffix = next.get(base) ?? 1;
      do name = base + "_" + suffix++;
      while (used.has(name) || reserved.has(name));
      next.set(base, suffix);
    }
    used.add(name);
    return { id, name };
  });
}

export function pivotPlan(
  plan: Plan,
  keys: Expr[],
  column: string,
  value: string,
  op: Reduction,
  labels?: readonly PivotLabel[],
): Plan {
  const groupNames = unique(rowKeys(keys).map((e) => e.name));
  const requested = labels?.map((label) => {
    if (typeof label === "string") return { name: label, id: undefined };
    if (!label || typeof label !== "object" || !Object.hasOwn(label, "value"))
      throw new TypeError("Expected a pivot label or { value, name }");
    return { name: label.name, id: key(label.value) };
  });
  const names =
    requested && unique([...groupNames, ...requested.map((l) => l.name)]);
  const projection = [...new Set([...refs(keys), column, value])];
  return {
    label: `Pivot ${column}`,
    names,
    parents: [plan],
    async *run(ctx) {
      const groups = new Map<
        string,
        { fields: Row; cells: Map<string, Accumulator> }
      >();
      const discovered = new Map<string, string>();
      const selected = new Set<string>();
      const byName = new Map<string, string | undefined>();
      for (const { id, name } of requested ?? []) {
        if (id === undefined) byName.set(name, undefined);
        else selected.add(id);
      }

      // Only output names use text. Cell identity follows groupBy for every key type.
      function include(label: unknown, id: string) {
        if (!requested) {
          if (!discovered.has(id)) discovered.set(id, pivotText(label, id));
          return true;
        }
        if (byName.size) {
          const name = pivotText(label, id);
          if (byName.has(name)) {
            const previous = byName.get(name);
            if (previous !== undefined && previous !== id)
              throw new Error(
                `Ambiguous pivot label "${name}". Use { value, name } to select an exact value.`,
              );
            byName.set(name, id);
            return true;
          }
        }
        return selected.has(id);
      }

      // Discover the schema and aggregate the same pass, including one-shot sources.
      for await (const b of plan.run({
        ...ctx,
        projection,
        schemaOnly: false,
      })) {
        requireColumns(b.names, projection);
        const vectors = ctx.schemaOnly ? [] : await b.vectors(keys);
        for (const [i, row] of b.rows.entries()) {
          const id = key(row[column]);
          const wanted = include(row[column], id);
          if (ctx.schemaOnly) continue;
          const values = vectors.map((v) => v[i]);
          const groupId = key(values);
          let group = groups.get(groupId);
          if (!group) {
            group = {
              fields: Object.fromEntries(
                groupNames.map((name, j) => [name, values[j]]),
              ),
              cells: new Map(),
            };
            groups.set(groupId, group);
          }
          if (!wanted) continue;
          let state = group.cells.get(id);
          if (!state) {
            state = new Accumulator(op);
            group.cells.set(id, state);
          }
          state.add(row[value]);
        }
      }
      const outputs =
        requested?.map(({ id, name }) => ({
          id: id ?? byName.get(name),
          name,
        })) ?? pivotNames(groupNames, discovered);
      function* rows() {
        for (const { fields, cells } of groups.values()) {
          yield {
            ...fields,
            ...Object.fromEntries(
              outputs.map(({ id, name }) => [
                name,
                id === undefined ? null : (cells.get(id)?.finish() ?? null),
              ]),
            ),
          };
        }
      }
      yield* batches(
        rows(),
        ctx,
        names ?? [...groupNames, ...outputs.map((l) => l.name)],
      );
    },
  };
}
export type SetOp =
  | "concat"
  | "union"
  | "unionAll"
  | "intersect"
  | "intersectAll"
  | "except"
  | "exceptAll";
export function setPlan(a: Plan, b: Plan, op: SetOp, byName = false): Plan {
  // Resolve each unknown schema from its first batch and replay that batch
  // in the same execution. Known schemas need no reads for a preview.
  const plan = resolveColumns(a, op, (left, leftNames) =>
    resolveColumns(b, op, (right, rightNames) => {
      const same = key(leftNames) === key(rightNames);
      const names = byName
        ? [...new Set([...leftNames, ...rightNames])]
        : leftNames;
      return {
        label: op,
        names: same || byName ? names : undefined,
        parents: [left, right],
        async *run(ctx) {
          if (!same && !byName)
            throw new Error("Expected identical column names and order");
          if (ctx.schemaOnly) {
            yield new Batch(names, [], ctx);
            return;
          }
          const input = { ...ctx, projection: undefined };
          if (op === "concat" || op === "unionAll" || op === "union") {
            const seen = op === "union" ? new Set<string>() : undefined;
            for (const parent of [left, right]) {
              for await (const batch of parent.run(input)) {
                let rows = same
                  ? batch.rows
                  : batch.rows.map((row) => project(row, names));
                if (seen)
                  rows = rows.filter((row) => {
                    const id = key(row);
                    if (seen.has(id)) return false;
                    seen.add(id);
                    return true;
                  });
                yield new Batch(names, rows, ctx);
              }
            }
            return;
          }

          const intersect = op === "intersect" || op === "intersectAll";
          const all = op === "intersectAll" || op === "exceptAll";
          const counts = new Map<string, number>();
          for await (const batch of right.run(input)) {
            for (const row of batch.rows) {
              const id = key(row);
              counts.set(id, all ? (counts.get(id) ?? 0) + 1 : 1);
            }
          }
          if (intersect && !counts.size) {
            yield new Batch(names, [], ctx);
            return;
          }
          for await (const batch of left.run(input)) {
            const rows = batch.rows.filter((row) => {
              const id = key(row);
              const count = counts.get(id) ?? 0;
              if (count) {
                if (count > 1) counts.set(id, count - 1);
                else if (intersect || all) counts.delete(id);
              } else if (!intersect && !all) {
                // EXCEPT DISTINCT also excludes previously emitted left keys.
                counts.set(id, 1);
              }
              return intersect ? count > 0 : count === 0;
            });
            yield new Batch(names, rows, ctx);
            if (intersect && !counts.size) return;
          }
        },
      };
    }),
  );
  return { ...plan, parents: [a, b] };
}

export function samplePlan(plan: Plan, fraction: number, seed: number) {
  if (!(fraction >= 0 && fraction <= 1))
    throw new RangeError("Fraction must be in [0, 1]");
  integer(seed, "seed");
  return {
    label: `Sample ${fraction}`,
    parents: [plan],
    async *run(ctx) {
      let state = seed >>> 0;
      for await (const b of plan.run(ctx)) {
        const rows = b.rows.filter(() => {
          state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
          return state / 2 ** 32 < fraction;
        });
        yield new Batch(b.names, rows, ctx);
      }
    },
  } satisfies Plan;
}

export interface AsOfOptions {
  on?: string;
  leftOn?: string;
  rightOn?: string;
  by?: string | readonly string[];
  leftBy?: string | readonly string[];
  rightBy?: string | readonly string[];
  strategy?: "backward" | "forward" | "nearest";
  /** Inclusive distance in the time column's units. Dates use milliseconds. */
  tolerance?: number | bigint;
  prefix?: string;
  suffix?: string;
}
type Time = number | bigint;

// Both sides of a streaming join share one clock. A later batch can introduce
// bigint ticks, so remember whether earlier values would lose precision or units.
function timeReader(tolerance: Time) {
  let ticks = typeof tolerance === "bigint",
    requiresNumber =
      !ticks && tolerance !== Infinity && !Number.isSafeInteger(tolerance);
  return (value: unknown): Time | null => {
    if (value == null) return null;
    const time = value instanceof Date ? value.getTime() : value;
    if (typeof time === "bigint") ticks = true;
    else if (typeof time !== "number" || !Number.isFinite(time))
      throw new TypeError(
        "As-of keys must be finite numbers, bigints or dates",
      );
    else if (value instanceof Date || !Number.isSafeInteger(time))
      requiresNumber = true;
    if (ticks && requiresNumber)
      throw new TypeError(
        "Use bigint or safe integer keys and tolerance in the same tick unit for bigint as-of joins",
      );
    return time;
  };
}

function timeDistance(a: Time, b: Time) {
  if (typeof a === "number" && typeof b === "number") {
    const distance = Math.abs(a - b);
    // Opposite safe integers can be more than MAX_SAFE_INTEGER ticks apart.
    if (
      distance <= Number.MAX_SAFE_INTEGER ||
      !Number.isSafeInteger(a) ||
      !Number.isSafeInteger(b)
    )
      return distance;
  }
  const difference = BigInt(a) - BigInt(b);
  return difference < 0n ? -difference : difference;
}

interface TimedRow {
  time: Time;
  row: Row;
}
function lookup(
  rows: TimedRow[],
  time: Time,
  strategy: AsOfOptions["strategy"],
) {
  let lo = 0,
    hi = rows.length;
  while (lo < hi) {
    const mid = lo + Math.floor((hi - lo) / 2);
    if (rows[mid].time < time) lo = mid + 1;
    else hi = mid;
  }
  const next = rows[lo],
    prev = rows[lo - 1];
  if (strategy === "forward" || (next && compare(next.time, time) === 0))
    return next;
  if (
    strategy === "nearest" &&
    next &&
    (!prev || timeDistance(next.time, time) <= timeDistance(time, prev.time))
  )
    return next;
  return prev;
}
export function asOfPlan(left: Plan, right: Plan, options: AsOfOptions): Plan {
  const {
    on,
    by,
    strategy = "backward",
    prefix,
    suffix,
    tolerance = Infinity,
  } = options;
  if (
    (on && (options.leftOn || options.rightOn)) ||
    (by && (options.leftBy || options.rightBy))
  )
    throw new Error("Choose shared or side-specific as-of keys");
  const lx = on ?? options.leftOn,
    rx = on ?? options.rightOn;
  const array = (v?: string | readonly string[]) =>
    typeof v === "string" ? [v] : [...(v ?? [])];
  const lg = array(by ?? options.leftBy),
    rg = array(by ?? options.rightBy);
  if (!lx || !rx || lg.length !== rg.length)
    throw new Error("As-of joins need time keys and matching group keys");
  if (
    (typeof tolerance !== "number" && typeof tolerance !== "bigint") ||
    !(tolerance >= 0) ||
    !["backward", "forward", "nearest"].includes(strategy)
  )
    throw new Error("Invalid as-of strategy or tolerance");
  function group(row: Row, keys: string[]) {
    const values = keys.map((k) => row[k]);
    return values.some((v) => v == null) ? null : key(values);
  }
  return {
    label: `AsOf ${strategy} [${lx}, ${rx}]`,
    parents: [left, right],
    async *run(ctx) {
      const input = { ...ctx, projection: undefined };
      const timeValue = timeReader(tolerance);
      const index = new Map<string, TimedRow[]>();
      let rightNames: string[] = [];
      const shared = new Set(
        [rx, ...rg].filter((v, i) => v === [lx, ...lg][i]),
      );
      for await (const b of right.run(input)) {
        requireColumns(b.names, [rx, ...rg]);
        rightNames = b.names.filter((n) => !shared.has(n));
        for (const row of b.rows) {
          const k = group(row, rg),
            time = timeValue(row[rx]);
          if (k == null || time == null) continue;
          if (!index.has(k)) index.set(k, []);
          index.get(k)!.push({ time, row });
        }
      }
      for (const [k, items] of index) {
        items.sort((a, b) => compare(a.time, b.time));
        index.set(
          k,
          items.filter(
            (r, i) => !i || compare(items[i - 1].time, r.time) !== 0,
          ),
        );
      }
      for await (const b of left.run(input)) {
        requireColumns(b.names, [lx, ...lg]);
        const output = rightNames.map((n) =>
          !b.names.includes(n)
            ? n
            : prefix != null || suffix != null
              ? (prefix ?? "") + n + (suffix ?? "")
              : "right." + n,
        );
        const names = unique([...b.names, ...output]);
        const rows = b.rows.map((row) => {
          const k = group(row, lg),
            time = timeValue(row[lx]);
          const found =
            k == null || time == null
              ? undefined
              : lookup(index.get(k) ?? [], time, strategy);
          const match =
            found &&
            time != null &&
            (tolerance === Infinity ||
              timeDistance(found.time, time) <= tolerance)
              ? found.row
              : undefined;
          return {
            ...row,
            ...Object.fromEntries(
              output.map((n, i) => [n, match?.[rightNames[i]] ?? null]),
            ),
          };
        });
        yield new Batch(names, rows, ctx);
      }
    },
  };
}
