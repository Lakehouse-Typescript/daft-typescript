import { compare, lookupKey, type LookupKey } from "../core.js";
import type { Reducer } from "../expr.js";

type FrameReader = (start: number, end: number) => unknown;

// Both ends of a ROWS frame move forward. Remove expired rows before
// admitting new ones, skipping the initial gap for following-only frames.
function rollingCount(values: unknown[], distinct: boolean): FrameReader {
  const frequencies = distinct ? new Map<LookupKey, number>() : undefined;
  let left = 0,
    right = 0,
    count = 0;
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
  return (start, end) => {
    while (left < start && left < right) {
      update(values[left++], -1);
    }
    left = start;
    right = Math.max(right, start);
    while (right < end) {
      update(values[right++], 1);
    }
    return frequencies?.size ?? count;
  };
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
  switch (op) {
    case "countAll":
      return (start, end) => Math.max(0, end - start);
    case "count":
    case "countDistinct":
      return rollingCount(values, op === "countDistinct");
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
      const width =
        upper === null
          ? values.length
          : Math.min(values.length, upper - lower + 1);
      return rollingExtreme(values, width, op === "max" ? 1 : -1);
    }
  }
}
