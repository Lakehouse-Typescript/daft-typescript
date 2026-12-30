import assert from "node:assert/strict";
import { performance } from "node:perf_hooks";
import { col, range, countRows } from "daft-typescript";
const n = Number(process.env.ROWS ?? 1_000_000);
assert.ok(Number.isSafeInteger(n) && n >= 100 && n <= 100_000_000);
const start = performance.now();
const grouped = range(n)
  .withColumn("bucket", col("id").mod(50))
  .groupBy("bucket")
  .agg(col("id").sum().alias("total"), countRows().alias("n"));
const rows = await grouped.collect({ batchSize: 2048 });
assert.equal(rows.length, 50);
assert.equal(
  rows.reduce((sum, row) => sum + row.n, 0),
  n,
);
assert.equal(
  rows.reduce((sum, row) => sum + row.total, 0),
  (n * (n - 1)) / 2,
);
const stats = performance.now();
const top = await range(n)
  .sort("id", true)
  .select("id")
  .limit(10)
  .collect({ batchSize: 2048 });
assert.deepEqual(
  top.map((row) => row.id),
  Array.from({ length: 10 }, (_, i) => n - 1 - i),
);
const sorted = performance.now();
const matches = await range(100)
  .join(range(n).select(col("id").mod(50).alias("id")), {
    how: "semi",
    on: "id",
  })
  .collect({ batchSize: 2048 });
assert.deepEqual(
  matches.map((r) => r.id),
  Array.from({ length: 50 }, (_, i) => i),
);
const end = performance.now();
console.log(
  JSON.stringify({
    rows: n,
    groups: rows.length,
    aggregateMs: Math.round(stats - start),
    topTenMs: Math.round(sorted - stats),
    semiJoinMs: Math.round(end - sorted),
    heapUsedMiB: Math.round(process.memoryUsage().heapUsed / 2 ** 20),
  }),
);
