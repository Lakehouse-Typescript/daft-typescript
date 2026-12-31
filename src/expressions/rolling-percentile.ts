import { checkFraction, percentileAt } from "../percentile.js";
import { compare, numberValue } from "../core.js";

// Sort row indices once per block. Stable ranks distinguish ties (including
// +0 and -0) so removing one occurrence keeps the order of the others.
function indexBlock(values: unknown[], first: number, limit: number) {
  const ids: number[] = [];
  for (let i = first; i < limit; i++) {
    if (values[i] != null) {
      numberValue(values[i]);
      ids.push(i);
    }
  }
  ids.sort((a, b) => compare(values[a], values[b]));
  const ranks = new Uint32Array(limit - first);
  for (let i = 0; i < ids.length; i++) {
    ranks[ids[i] - first] = i + 1;
  }

  // A Fenwick tree counts active rows by rank. Rank zero marks a null.
  const counts = new Uint32Array(ids.length + 1);
  let count = 0;
  function update(row: number, delta: number) {
    const rank = ranks[row - first];
    if (!rank) {
      return;
    }
    count += delta;
    for (let i = rank; i < counts.length; i += (i & -i) >>> 0) {
      counts[i] += delta;
    }
  }

  // Skip whole prefixes containing at most k active rows.
  const top = 2 ** Math.floor(Math.log2(ids.length));
  function at(k: number) {
    let index = 0;
    for (let step = top; step > 0; step >>>= 1) {
      const next = index + step;
      if (next < counts.length && counts[next] <= k) {
        index = next;
        k -= counts[next];
      }
    }
    return values[ids[index]] as number;
  }

  let left = first,
    right = first;
  function select(start: number, end: number, fraction: number) {
    while (left < start) {
      update(left++, -1);
    }
    while (right < end) {
      update(right++, 1);
    }
    return percentileAt(count, fraction, at);
  }
  return { limit, select };
}

export function rollingPercentile(
  values: unknown[],
  fraction: number,
  lastEnd: number,
) {
  checkFraction(fraction);
  let block: ReturnType<typeof indexBlock> | undefined;
  return (start: number, end: number) => {
    if (start >= end) {
      return null;
    }
    if (!block || end > block.limit) {
      // Both edges advance by at most one row. Index one more frame's
      // worth of inputs, amortizing setup over at least 32 narrow frames.
      const limit = Math.min(lastEnd, end + Math.max(32, end - start));
      block = indexBlock(values, start, limit);
    }
    return block.select(start, end, fraction);
  };
}
