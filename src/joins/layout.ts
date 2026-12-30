import { requireColumns, unique, valueAt, type Row } from "../core.js";

interface Output {
  name: string;
  left?: string;
  right?: string;
}

// Name collisions depend on both complete schemas, even when a projection drops
// the conflicting left field. Only a right or full join needs both shared keys.
export function joinLayout(
  left: string[],
  right: string[],
  shared: Set<string>,
  { prefix, suffix }: { prefix?: string; suffix?: string },
  coalesce = false,
) {
  const leftNames = new Set(left);
  const columns: Output[] = left.map((name) => ({
    name,
    left: name,
    right:
      coalesce && shared.has(name) && right.includes(name) ? name : undefined,
  }));
  for (const name of right) {
    const conflict = leftNames.has(name);
    if (conflict && shared.has(name)) {
      continue;
    }
    const renamed =
      prefix != null || suffix != null
        ? `${prefix ?? ""}${name}${suffix ?? ""}`
        : "right." + name;
    columns.push({ name: conflict ? renamed : name, right: name });
  }
  const names = unique(columns.map((c) => c.name));
  const fields = new Map(columns.map((c) => [c.name, c]));
  function select(projection?: string[]) {
    const output = projection ?? names;
    if (projection) {
      requireColumns(names, output);
    }
    const selected = output.map((name) => fields.get(name)!);
    const shape = Object.fromEntries(output.map((n) => [n, null]));
    return {
      names: output,
      needed(side: "left" | "right", keys: string[]) {
        if (!projection) {
          return;
        }
        const needs = new Set(keys);
        for (const col of selected) {
          if (col[side]) {
            needs.add(col[side]);
          }
        }
        return [...needs];
      },
      combine(a?: Row, b?: Row): Row {
        const out: Row = { ...shape };
        for (const c of selected) {
          if (a && c.left) {
            out[c.name] = valueAt(a, c.left);
          } else if (b && c.right) {
            out[c.name] = valueAt(b, c.right);
          }
        }
        return out;
      },
    };
  }
  return { names, select };
}
