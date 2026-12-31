import {
  integer,
  key,
  listValue,
  project,
  requireColumns,
  unique,
  type Row,
  type Context,
} from "./core.js";
import { Batch, refs, rowKeys, type Expr } from "./expr.js";
import { SelectedBatch } from "./expressions/batch.js";
import {
  aggregatePlan,
  batches,
  materialize,
  resolveColumns,
  schemaNames,
  type Plan,
} from "./plan.js";
import { Accumulator, type Reduction } from "./aggregate.js";

export { joinPlan, type JoinOptions, type JoinType } from "./joins/hash.js";
export { asOfPlan, type AsOfOptions } from "./joins/asof.js";

export async function partition(b: Batch, keys: Expr[]) {
  const columns = await b.vectors(rowKeys(keys));
  const groups = new Map<string, { fields: Row; indices: number[] }>();
  for (let i = 0; i < b.rows.length; i++) {
    const values = columns.map((c) => c[i]),
      k = key(values);
    if (!groups.has(k)) {
      groups.set(k, {
        fields: Object.fromEntries(keys.map((e, j) => [e.name, values[j]])),
        indices: [],
      });
    }
    groups.get(k)!.indices.push(i);
  }
  return groups.values();
}
export function groupPlan(plan: Plan, keys: Expr[], aggs: Expr[]): Plan {
  if (!keys.length) {
    throw new Error("Expected group keys");
  }
  if (aggs.some((e) => e.scope !== "aggregate")) {
    throw new Error("Expected aggregate expressions");
  }
  rowKeys(keys);
  if (aggs.every((e) => e.reducer)) {
    return aggregatePlan(plan, keys, aggs);
  }
  const names = unique([...keys, ...aggs].map((e) => e.name));
  return {
    label: `GroupBy [${keys.map((e) => e.name).join(", ")}] Aggregate [${aggs.map((e) => e.name).join(", ")}]`,
    parents: [plan],
    names,
    async *run(ctx) {
      const selected = aggs.filter(
        (e) => !ctx.projection || ctx.projection.includes(e.name),
      );
      if (selected.every((e) => e.reducer)) {
        yield* aggregatePlan(plan, keys, selected).run(ctx);
        return;
      }
      const b = await materialize(plan, {
        ...ctx,
        projection: refs([...keys, ...selected]),
      });
      const groups = await partition(b, keys);
      async function* rows() {
        for (const { fields, indices } of groups) {
          // Reuse key inputs at their original row positions, even for batch UDFs.
          const group = new SelectedBatch(b, indices);
          const results = await Promise.all(selected.map((a) => group.eval(a)));
          yield {
            ...fields,
            ...Object.fromEntries(
              selected.map((a, i) => [a.name, results[i][0]]),
            ),
          };
        }
      }
      yield* batches(
        rows(),
        ctx,
        [...keys, ...selected].map((e) => e.name),
      );
    },
  };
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
  if (!names.length) {
    throw new Error("Expected a list column");
  }
  unique(names);
  const { indexColumn, ignoreEmptyAndNull } = options;
  const resolve = (columns: string[]) =>
    unique([...columns, ...(indexColumn ? [indexColumn] : [])]);
  return {
    label: `Explode [${names.join(", ")}]`,
    names: parent.names && resolve(parent.names),
    parents: [parent],
    async *run(ctx) {
      if (ctx.schemaOnly) {
        yield new Batch(resolve(await schemaNames(parent, ctx)), [], ctx);
        return;
      }
      const projection =
        ctx.projection && (parent.names || !indexColumn)
          ? [
              ...new Set([
                ...names,
                ...ctx.projection.filter((n) => n !== indexColumn),
              ]),
            ]
          : undefined;
      for await (const batch of parent.run({ ...ctx, projection })) {
        requireColumns(batch.names, names);
        const output = resolve(batch.names);
        function* rows() {
          for (const row of batch.rows) {
            const lists = names.map((n) =>
              row[n] == null ? [] : listValue(row[n]),
            );
            const n = lists[0].length;
            if (lists.some((v) => v.length !== n)) {
              throw new Error("Exploded columns must have matching lengths");
            }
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
export function unpivotPlan(
  parent: Plan,
  keep: readonly string[],
  values: readonly string[],
  variableName: string,
  valueName: string,
): Plan {
  const names = unique([...keep, variableName, valueName]);
  const plan = resolveColumns(parent, "Unpivot", (input, fields) => {
    const cols = values.length
      ? values
      : fields.filter((n) => !keep.includes(n));
    return {
      label: "Unpivot",
      names,
      parents: [input],
      async *run(ctx) {
        requireColumns(fields, [...keep, ...values]);
        const wantValues =
          !ctx.projection || ctx.projection.includes(valueName);
        const selectedIds = keep.filter(
          (n) => !ctx.projection || ctx.projection.includes(n),
        );
        const projection = [
          ...new Set([...selectedIds, ...(wantValues ? cols : [])]),
        ];
        for await (const b of input.run({ ...ctx, projection })) {
          function* rows() {
            for (const row of b.rows) {
              const ids = project(row, selectedIds);
              for (const name of cols) {
                yield {
                  ...ids,
                  [variableName]: name,
                  [valueName]: wantValues ? row[name] : null,
                };
              }
            }
          }
          yield* batches(rows(), ctx, names);
        }
      },
    };
  });
  return { ...plan, names };
}

export type PivotLabel =
  string | { readonly value: unknown; readonly name: string };

function pivotText(value: unknown, id: string) {
  // A struct may have a null prototype or a field named toString.
  if (
    value &&
    typeof value === "object" &&
    typeof value.toString !== "function"
  ) {
    return id;
  }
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
      do {
        name = base + "_" + suffix++;
      } while (used.has(name) || reserved.has(name));
      next.set(base, suffix);
    }
    used.add(name);
    return { id, name };
  });
}

function pivotLabel(label: PivotLabel) {
  if (typeof label === "string") {
    return { name: label, id: undefined };
  }
  if (!label || typeof label !== "object" || !Object.hasOwn(label, "value")) {
    throw new TypeError("Expected a pivot label or { value, name }");
  }
  return { name: label.name, id: key(label.value) };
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
  const requested = labels?.map(pivotLabel);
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
        if (id === undefined) {
          byName.set(name, undefined);
        } else {
          selected.add(id);
        }
      }

      // Only output names use text. Cell identity follows groupBy for every key type.
      function include(label: unknown, id: string) {
        if (!requested) {
          if (!discovered.has(id)) {
            discovered.set(id, pivotText(label, id));
          }
          return true;
        }
        if (byName.size) {
          const name = pivotText(label, id);
          if (byName.has(name)) {
            const previous = byName.get(name);
            if (previous !== undefined && previous !== id) {
              throw new Error(
                `Ambiguous pivot label "${name}". Use { value, name } to select an exact value.`,
              );
            }
            byName.set(name, id);
            return true;
          }
        }
        return selected.has(id);
      }

      // Discover the schema and aggregate the same pass, including one-shot sources.
      for await (const b of plan.run({
        ...ctx,
        projection: ctx.schemaOnly ? [column] : projection,
        schemaOnly: false,
      })) {
        requireColumns(b.names, ctx.schemaOnly ? [column] : projection);
        const vectors = ctx.schemaOnly ? [] : await b.vectors(keys);
        for (const [i, row] of b.rows.entries()) {
          const id = key(row[column]);
          const wanted = include(row[column], id);
          if (ctx.schemaOnly) {
            continue;
          }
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
          if (!wanted) {
            continue;
          }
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
async function* concatenate(
  parents: Plan[],
  names: string[],
  same: boolean,
  ctx: Context,
  maxRows?: number,
) {
  const selected = ctx.projection ?? names;
  requireColumns(names, selected);
  let remaining = maxRows ?? Infinity;
  for (const parent of parents) {
    const projection = selected.filter((n) => parent.names!.includes(n));
    for await (const batch of parent.run({ ...ctx, projection }, remaining)) {
      const rows =
        same && !ctx.projection
          ? batch.rows
          : batch.rows.map((row) => project(row, selected));
      yield new Batch(selected, rows, ctx);
      remaining -= rows.length;
      if (remaining <= 0) {
        return;
      }
    }
  }
}
export function setPlan(a: Plan, b: Plan, op: SetOp, byName = false): Plan {
  const append = op === "concat" || op === "unionAll";
  const options = { forwardLimit: append };
  // Resolve each unknown schema from its first batch and replay that batch
  // in the same execution. Known schemas need no reads for a preview.
  const plan = resolveColumns(
    a,
    op,
    (left, leftNames) =>
      resolveColumns(
        b,
        op,
        (right, rightNames) => {
          const same = key(leftNames) === key(rightNames);
          const names = byName
            ? [...new Set([...leftNames, ...rightNames])]
            : leftNames;
          return {
            label: op,
            names: same || byName ? names : undefined,
            parents: [left, right],
            async *run(ctx, maxRows) {
              if (!same && !byName) {
                throw new Error("Expected identical column names and order");
              }
              if (ctx.schemaOnly) {
                yield new Batch(names, [], ctx);
                return;
              }
              const input = { ...ctx, projection: undefined };
              if (append) {
                yield* concatenate([left, right], names, same, ctx, maxRows);
                return;
              }
              if (op === "union") {
                const seen = new Set<string>();
                for (const parent of [left, right]) {
                  for await (const batch of parent.run(input)) {
                    const aligned = same
                      ? batch.rows
                      : batch.rows.map((row) => project(row, names));
                    const rows = aligned.filter((row) => {
                      const id = key(row);
                      if (seen.has(id)) {
                        return false;
                      }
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
                    if (count > 1) {
                      counts.set(id, count - 1);
                    } else if (intersect || all) {
                      counts.delete(id);
                    }
                  } else if (!intersect && !all) {
                    // EXCEPT DISTINCT also excludes previously emitted left keys.
                    counts.set(id, 1);
                  }
                  return intersect ? count > 0 : count === 0;
                });
                yield new Batch(names, rows, ctx);
                if (intersect && !counts.size) {
                  return;
                }
              }
            },
          };
        },
        { ...options, sharedLimit: append },
      ),
    options,
  );
  return { ...plan, parents: [a, b] };
}

export function samplePlan(plan: Plan, fraction: number, seed: number) {
  if (!(fraction >= 0 && fraction <= 1)) {
    throw new RangeError("Fraction must be in [0, 1]");
  }
  integer(seed, "seed");
  return {
    label: `Sample ${fraction}`,
    names: plan.names,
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
