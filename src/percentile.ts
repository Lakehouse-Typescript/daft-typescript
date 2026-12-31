import { compare } from "./core.js";

export function checkFraction(fraction: number) {
  if (!(fraction >= 0 && fraction <= 1)) {
    throw new RangeError("Percentile must be in [0, 1]");
  }
}

export function percentileAt(
  count: number,
  fraction: number,
  at: (rank: number) => number,
) {
  if (!count) {
    return null;
  }
  const pos = fraction * (count - 1),
    low = Math.floor(pos);
  const a = at(low),
    weight = pos - low;
  if (weight === 0) {
    return a;
  }
  const b = at(low + 1);
  if (a === b) {
    return a;
  }
  if (weight === 0.5) {
    const sum = a + b;
    return Number.isFinite(sum) ? sum / 2 : a / 2 + b / 2;
  }
  return (a < 0 && b > 0) || !Number.isFinite(a) || !Number.isFinite(b)
    ? a * (1 - weight) + b * weight
    : a + (b - a) * weight;
}

// Both ranks used by linear interpolation are requested in ascending order.
// Partition only the remaining range. Equal values are already at their final
// ranks, so a second lookup can skip the entire tie or continue to its right.
function rankReader(values: number[]) {
  let left = 0,
    right = values.length,
    budget = 6 * values.length;
  return (rank: number) => {
    while (left <= rank && rank < right) {
      // Limit total partition work even when the middle pivot is repeatedly poor.
      budget -= right - left;
      if (budget < 0) {
        values.sort(compare);
        left = values.length;
        break;
      }
      const pivot = values[left + Math.floor((right - left) / 2)];
      let lower = left,
        upper = right,
        i = left;
      while (i < upper) {
        const value = values[i];
        const order = compare(value, pivot);
        if (order < 0) {
          values[i++] = values[lower];
          values[lower++] = value;
        } else if (order > 0) {
          values[i] = values[--upper];
          values[upper] = value;
        } else {
          i++;
        }
      }
      if (rank < lower) {
        right = lower;
      } else {
        left = upper;
      }
    }
    return values[rank];
  };
}

export class Percentile {
  private readonly values: number[] = [];
  constructor(private readonly fraction: number) {
    checkFraction(fraction);
  }

  add(value: number) {
    // At the endpoints keep the first minimum or last maximum, including
    // the sign of a zero tied with another zero in the stable ordering.
    if (!this.values.length || (this.fraction > 0 && this.fraction < 1)) {
      this.values.push(value);
      return;
    }
    const order = compare(value, this.values[0]);
    if (this.fraction === 0 ? order < 0 : order >= 0) {
      this.values[0] = value;
    }
  }

  finish() {
    const values = this.values;
    if (values.length < 2) {
      return values[0] ?? null;
    }
    // Partitioning can reorder tied zeros. A stable sort preserves their signs.
    if (values.length < 32 || values.some((v) => Object.is(v, -0))) {
      values.sort(compare);
      return percentileAt(values.length, this.fraction, (i) => values[i]);
    }
    return percentileAt(values.length, this.fraction, rankReader(values));
  }
}
