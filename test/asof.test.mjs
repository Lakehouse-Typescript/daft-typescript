import assert from "node:assert/strict";
import test from "node:test";
import { tableFromArrays, timestamp, vectorFromArray } from "arrow-typescript";
import { writeParquet } from "parquet-typescript";
import { fromArrow, fromColumns, fromRows, readParquet } from "daft-typescript";

test("as-of joins match Arrow and Parquet nanoseconds in the same millisecond", async () => {
  const t = 1_700_000_000_000_000_000n;
  const at = [t + 1n, t + 2n, t + 3n, t + 5n, t - 1n, null, t];
  const trades = fromArrow(
    tableFromArrays({
      at: vectorFromArray(at, timestamp("ns", "UTC")),
      symbol: ["A", "A", "A", "A", "A", "A", null],
    }),
  );
  const quotes = readParquet(
    writeParquet(
      [
        { name: "at", type: "timestamptz_ns" },
        { name: "symbol", type: "string" },
        { name: "quote", type: "string" },
      ],
      [
        { at: t + 2n, symbol: "A", quote: "late" },
        { at: t + 1n, symbol: "B", quote: "other" },
        { at: t, symbol: "A", quote: "early" },
        { at: t + 2n, symbol: "A", quote: "duplicate" },
      ],
    ),
  );
  for (const [strategy, expected] of [
    ["backward", ["early", "late", "late", null, null, null, null]],
    ["forward", ["late", "late", null, null, "early", null, null]],
    ["nearest", ["late", "late", "late", null, "early", null, null]],
  ]) {
    const report = trades.joinAsof(quotes, {
      on: "at",
      by: "symbol",
      strategy,
      tolerance: 1n,
    });
    for (const batchSize of [1, 3, 16]) {
      const columns = await report.toColumns({ batchSize });
      assert.deepEqual(columns.at, at);
      assert.deepEqual(columns.quote, expected, strategy);
    }
  }
});

test("mixed safe integers and bigint ticks share exact keys and distances", async () => {
  const max = Number.MAX_SAFE_INTEGER;
  const events = fromColumns({ t: [0, -1n, 1n, null] });
  const changes = fromColumns({
    start: [1, -1n, 1n, null],
    label: ["first", "earlier", "duplicate", "missing"],
  });
  const options = { leftOn: "t", rightOn: "start", strategy: "nearest" };
  for (const tolerance of [0, 0n, 1, 1n, Infinity]) {
    const result = events.joinAsof(changes, { ...options, tolerance });
    assert.deepEqual(await result.toColumns({ batchSize: 1 }), {
      t: [0, -1n, 1n, null],
      start: [tolerance ? 1 : null, -1n, 1, null],
      label: [tolerance ? "first" : null, "earlier", "first", null],
    });
  }

  const wide = 1n << 100n;
  const targets = fromRows([{ t: -max }, { t: -wide }]);
  const reference = fromRows([{ start: max - 1 }]);
  const distance = 2n * BigInt(max) - 1n;
  for (const tolerance of [distance - 1n, distance, wide + BigInt(max)]) {
    const result = targets.joinAsof(reference, { ...options, tolerance });
    assert.deepEqual((await result.toColumns()).start, [
      tolerance >= distance ? max - 1 : null,
      tolerance >= wide + BigInt(max - 1) ? max - 1 : null,
    ]);
  }
  const candidates = fromColumns({ start: [-wide, wide + 1n] });
  const nearest = fromRows([{ t: 0n }]).joinAsof(candidates, options);
  assert.deepEqual(await nearest.collect(), [{ t: 0n, start: -wide }]);
});

test("bigint joins check both time columns and the tolerance across batches", async () => {
  const ticks = fromRows([{ t: 0n }]);
  for (const t of [0.5, 2 ** 53, new Date(0)]) {
    const values = fromRows([{ t: 1 }, { t }]);
    for (const [left, right] of [
      [ticks, values],
      [values, ticks],
    ]) {
      await assert.rejects(
        left.joinAsof(right, { on: "t" }).collect({ batchSize: 1 }),
        /safe integer keys and tolerance/,
      );
    }
  }
  for (const tolerance of [1.5, 2 ** 53]) {
    await assert.rejects(
      ticks.joinAsof(ticks, { on: "t", tolerance }).collect(),
      /safe integer keys and tolerance/,
    );
  }
  for (const tolerance of [-1n, -1, NaN, "1", null]) {
    assert.throws(
      () => ticks.joinAsof(ticks, { on: "t", tolerance }),
      /Invalid as-of/,
    );
  }
  for (const t of [NaN, Infinity, new Date(NaN), "1"]) {
    await assert.rejects(
      ticks.joinAsof(fromRows([{ t }]), { on: "t" }).collect(),
      /As-of keys/,
    );
  }
});
