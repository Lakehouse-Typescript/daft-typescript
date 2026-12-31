import { RunningSum } from "../aggregate.js";
import {
  bool,
  compare,
  lookupKey,
  numberValue,
  type LookupKey,
} from "../core.js";
import type { Reducer } from "../expr.js";

type FrameReader = (start: number, end: number) => unknown;

// Both ends of a ROWS frame move forward. Remove expired rows before
// admitting new ones, skipping the initial gap for following-only frames.
function rollingValues(
  values: unknown[],
  update: (value: unknown, delta: number) => void,
  finish: () => unknown,
): FrameReader {
  let left = 0,
    right = 0;
  return (start, end) => {
    while (left < start && left < right) {
      update(values[left++], -1);
    }
    left = start;
    right = Math.max(right, start);
    while (right < end) {
      update(values[right++], 1);
    }
    return finish();
  };
}

function rollingCount(values: unknown[], distinct: boolean): FrameReader {
  const frequencies = distinct ? new Map<LookupKey, number>() : undefined;
  let count = 0;
  function update(value: unknown, delta: number) {
    if (value == null) {
      return;
    }
    if (!frequencies) {
      count += delta;
      return;
    }
    const k = lookupKey(value);
    const n = (frequencies.get(k) ?? 0) + delta;
    if (n === 0) {
      frequencies.delete(k);
    } else {
      frequencies.set(k, n);
    }
  }
  return rollingValues(values, update, () => frequencies?.size ?? count);
}

function rollingSet(values: unknown[], width: number): FrameReader {
  // Match the aggregate's Map: the first occurrence determines order, but
  // the last one supplies the value (e.g. -0 and +0 share a key).
  type Entry = { key: LookupKey; first: number; last: number };
  const active = new Map<LookupKey, Entry>();
  const ordered: Entry[] = [];
  // Link equal rows by index. Expire rows before reusing their slots.
  const next = new Uint32Array(width);
  let cursor = 0;
  return (start, end) => {
    while (ordered.length && ordered[0].first < start) {
      const entry = ordered.shift()!;
      if (entry.first === entry.last) {
        active.delete(entry.key);
      } else {
        entry.first = next[entry.first % width];
        // Only the oldest key can move. Reinsertion costs at most one
        // pass over the distinct values we already need to emit.
        let i = 0;
        while (i < ordered.length && ordered[i].first < entry.first) {
          i++;
        }
        ordered.splice(i, 0, entry);
      }
    }
    for (cursor = Math.max(cursor, start); cursor < end; cursor++) {
      if (values[cursor] == null) {
        continue;
      }
      const key = lookupKey(values[cursor]);
      const entry = active.get(key);
      if (entry) {
        next[entry.last % width] = cursor;
        entry.last = cursor;
      } else {
        const added = { key, first: cursor, last: cursor };
        active.set(key, added);
        ordered.push(added);
      }
    }
    return ordered.map((entry) => values[entry.last]);
  };
}

function rollingAnyValue(values: unknown[]): FrameReader {
  // The first non-null value remains the answer until it leaves the frame.
  let cursor = 0;
  return (start, end) => {
    cursor = Math.max(cursor, start);
    while (cursor < end && values[cursor] == null) {
      cursor++;
    }
    return cursor < end ? values[cursor] : null;
  };
}

function rollingBoolean(values: unknown[], and: boolean): FrameReader {
  let trues = 0,
    falses = 0;
  function update(value: unknown, delta: number) {
    const flag = bool(value);
    if (flag === true) {
      trues += delta;
    } else if (flag === false) {
      falses += delta;
    }
  }
  return rollingValues(values, update, () => {
    if (!trues && !falses) {
      return null;
    }
    return and ? falses === 0 : trues > 0;
  });
}

function rollingSum(values: unknown[], mean: boolean): FrameReader {
  const sum = new RunningSum();
  let count = 0,
    wide: bigint | undefined,
    positive = 0,
    negative = 0,
    nan = 0;

  function update(value: unknown, delta: number) {
    if (value == null) {
      return;
    }
    if (typeof value === "bigint" && !mean && (!count || wide !== undefined)) {
      wide = (wide ?? 0n) + (delta === 1 ? value : -value);
      count += delta;
      if (!count) {
        wide = undefined;
      }
      return;
    }
    if (wide !== undefined) {
      throw new TypeError("Cannot sum bigint and number values together");
    }
    const n = numberValue(value);
    count += delta;
    // Subtract from the unrounded expansion. Non-finite values have no
    // additive inverse, so track their lifetimes outside the finite total.
    if (Number.isFinite(n)) {
      sum.add(delta * n);
    } else if (n === Infinity) {
      positive += delta;
    } else if (n === -Infinity) {
      negative += delta;
    } else {
      nan += delta;
    }
  }
  return rollingValues(values, update, () => {
    if (!count) {
      return null;
    }
    if (nan || (positive && negative)) {
      return NaN;
    }
    if (positive || negative) {
      return positive ? Infinity : -Infinity;
    }
    return wide ?? sum.result(mean ? count : 1);
  });
}

function rollingExtreme(
  values: unknown[],
  width: number,
  direction: number,
): FrameReader {
  // A monotone deque keeps the winning index at the front. Retain ties in
  // arrival order because equal values can have different types (1 and 1n).
  const queue = new Uint32Array(width);
  let head = 0,
    tail = 0,
    cursor = 0;
  return (start, end) => {
    while (head < tail && queue[head % width] < start) {
      head++;
    }
    for (cursor = Math.max(cursor, start); cursor < end; cursor++) {
      const value = values[cursor];
      if (value == null) {
        continue;
      }
      while (
        head < tail &&
        compare(value, values[queue[(tail - 1) % width]]) * direction > 0
      ) {
        tail--;
      }
      queue[tail++ % width] = cursor;
    }
    return head === tail ? null : values[queue[head % width]];
  };
}

export function rollingFrame(
  reducer: Reducer | undefined,
  values: unknown[],
  lower: number | null,
  upper: number | null,
): FrameReader | undefined {
  if (!reducer || reducer.create || lower === null) {
    return;
  }
  const { op } = reducer;
  const width =
    upper === null ? values.length : Math.min(values.length, upper - lower + 1);
  switch (op) {
    case "first":
      return (start, end) => (start < end ? (values[start] ?? null) : null);
    case "last":
      return (start, end) => (start < end ? (values[end - 1] ?? null) : null);
    case "anyValue":
      return rollingAnyValue(values);
    case "boolAnd":
    case "boolOr":
      return rollingBoolean(values, op === "boolAnd");
    case "countAll":
      return (start, end) => Math.max(0, end - start);
    case "count":
    case "countDistinct":
      return rollingCount(values, op === "countDistinct");
    case "set":
      return rollingSet(values, width);
    case "sum":
    case "mean":
      return rollingSum(values, op === "mean");
    case "min":
    case "max": {
      // Comparing two losing nested values may reach fields that the
      // ordinary reduction never compares, including incompatible types.
      if (
        values.some(
          (v) =>
            v != null &&
            typeof v === "object" &&
            !(v instanceof Date) &&
            !(v instanceof Uint8Array),
        )
      ) {
        return;
      }
      return rollingExtreme(values, width, op === "max" ? 1 : -1);
    }
  }
}
