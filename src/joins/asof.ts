import { compare, key, requireColumns, type Row } from "../core.js";
import { Batch } from "../expr.js";
import { schemaNames, type Plan } from "../plan.js";
import { joinLayout } from "./layout.js";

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
    if (value == null) {
      return null;
    }
    const time = value instanceof Date ? value.getTime() : value;
    if (typeof time === "bigint") {
      ticks = true;
    } else if (typeof time !== "number" || !Number.isFinite(time)) {
      throw new TypeError(
        "As-of keys must be finite numbers, bigints or dates",
      );
    } else if (value instanceof Date || !Number.isSafeInteger(time)) {
      requiresNumber = true;
    }
    if (ticks && requiresNumber) {
      throw new TypeError(
        "Use bigint or safe integer keys and tolerance in the same tick unit for bigint as-of joins",
      );
    }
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
    ) {
      return distance;
    }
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
    if (rows[mid].time < time) {
      lo = mid + 1;
    } else {
      hi = mid;
    }
  }
  const next = rows[lo],
    prev = rows[lo - 1];
  if (strategy === "forward" || (next && compare(next.time, time) === 0)) {
    return next;
  }
  if (
    strategy === "nearest" &&
    next &&
    (!prev || timeDistance(next.time, time) <= timeDistance(time, prev.time))
  ) {
    return next;
  }
  return prev;
}
export function asOfPlan(left: Plan, right: Plan, options: AsOfOptions): Plan {
  const { on, by, strategy = "backward", tolerance = Infinity } = options;
  if (
    (on && (options.leftOn || options.rightOn)) ||
    (by && (options.leftBy || options.rightBy))
  ) {
    throw new Error("Choose shared or side-specific as-of keys");
  }
  const lx = on ?? options.leftOn,
    rx = on ?? options.rightOn;
  const array = (v?: string | readonly string[]) =>
    typeof v === "string" ? [v] : [...(v ?? [])];
  const lg = array(by ?? options.leftBy),
    rg = array(by ?? options.rightBy);
  if (!lx || !rx || lg.length !== rg.length) {
    throw new Error("As-of joins need time keys and matching group keys");
  }
  if (
    (typeof tolerance !== "number" && typeof tolerance !== "bigint") ||
    !(tolerance >= 0) ||
    !["backward", "forward", "nearest"].includes(strategy)
  ) {
    throw new Error("Invalid as-of strategy or tolerance");
  }
  function group(row: Row, keys: string[]) {
    const values = keys.map((k) => row[k]);
    return values.some((v) => v == null) ? null : key(values);
  }
  const leftKeys = [lx, ...lg];
  const rightKeys = [rx, ...rg];
  const shared = new Set(rightKeys.filter((v, i) => v === leftKeys[i]));
  const layout = (ln: string[], rn: string[]) =>
    joinLayout(ln, rn, shared, options);
  const known =
    left.names && right.names ? layout(left.names, right.names) : undefined;
  return {
    label: `AsOf ${strategy} [${lx}, ${rx}]`,
    parents: [left, right],
    names: known?.names,
    async *run(ctx, maxRows) {
      if (ctx.schemaOnly) {
        const names = layout(
          await schemaNames(left, ctx),
          await schemaNames(right, ctx),
        ).names;
        yield new Batch(names, [], ctx);
        return;
      }
      const output = known?.select(ctx.projection);
      const timeValue = timeReader(tolerance);
      const index = new Map<string, TimedRow[]>();
      let rightNames: string[] = [];
      for await (const b of right.run({
        ...ctx,
        projection: output?.needed("right", rightKeys),
      })) {
        requireColumns(b.names, rightKeys);
        rightNames = b.names;
        for (const row of b.rows) {
          const k = group(row, rg),
            time = timeValue(row[rx]);
          if (k == null || time == null) {
            continue;
          }
          if (!index.has(k)) {
            index.set(k, []);
          }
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
      const input = { ...ctx, projection: output?.needed("left", leftKeys) };
      for await (const b of left.run(input, maxRows)) {
        requireColumns(b.names, leftKeys);
        const current =
          output ?? layout(b.names, rightNames).select(ctx.projection);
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
          return current.combine(row, match);
        });
        yield new Batch(current.names, rows, ctx);
      }
    },
  };
}
