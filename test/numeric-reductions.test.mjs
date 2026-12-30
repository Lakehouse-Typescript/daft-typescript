import assert from "node:assert/strict";
import test from "node:test";
import { col, fromColumns, sql } from "daft-typescript";

const x = col("x");
const stats = (values, batchSize = 1) =>
  fromColumns({ x: values })
    .agg(
      x.sum().alias("sum"),
      x.mean().alias("mean"),
      x.variance().alias("variance"),
      x.stddev().alias("sd"),
      x.median().alias("median"),
    )
    .collect({ batchSize })
    .then(([row]) => row);

test("cancellation preserves residuals across batches, groups and running windows", async () => {
  const values = [1e16, null, 1, -1e16];
  for (const size of [1, 2, 4, 128]) {
    const { sum, mean } = await stats(values, size);
    assert.equal(sum, 1);
    assert.equal(mean, 1 / 3);
  }
  const data = fromColumns({ x: values, k: ["a", "b", "a", "a"] });
  const grouped = await data
    .groupBy("k")
    .agg(x.sum())
    .sort("k")
    .collect({ batchSize: 1 });
  assert.deepEqual(grouped, [
    { k: "a", x: 1 },
    { k: "b", x: null },
  ]);
  const running = x.sum().over({ rows: [null, 0] });
  assert.deepEqual(await data.select(running).toColumns(), {
    x: [1e16, 1e16, 1e16, 1],
  });
  assert.deepEqual(
    await sql("SELECT sum(x) AS total, avg(x) AS average FROM data", {
      data,
    }).collect(),
    [{ total: 1, average: 1 / 3 }],
  );
});

test("variance retains differences near a large offset", async () => {
  for (const base of [0, 1e16, -1e16]) {
    const { sd, variance } = await stats([base, base + 2]);
    assert.equal(variance, 2);
    assert.equal(sd, Math.SQRT2);
    assert.equal((await stats([base + 2, base, base + 4])).variance, 4);
  }
});

test("multiple cancellation scales keep the smallest surviving term", async () => {
  const unit = 2 ** 1023;
  const step = 2 ** 970;
  const tiny = 2 ** -200;
  assert.equal((await stats([unit, unit - step])).mean, unit);
  for (const values of [
    [1e285, 1, tiny, -1e285, -1],
    [tiny, 1e285, -1, -1e285, 1],
  ]) {
    const { sum, mean } = await stats(values);
    assert.equal(sum, tiny);
    assert.equal(mean, tiny / values.length);
  }
  assert.equal(
    (await stats([unit, -(unit - step), step / 4])).sum,
    1.25 * step,
  );
  assert.equal(
    (await stats([unit, unit, Number.MIN_VALUE, -unit, -unit])).sum,
    Number.MIN_VALUE,
  );
});

test("rounding uses the full remainder even at the overflow boundary", async () => {
  for (const sign of [-1, 1]) {
    const high = sign * Number.MAX_VALUE;
    const step = sign * 2 ** 970;
    assert.equal((await stats([high, step, -sign])).sum, high);
    assert.equal((await stats([high, step])).sum, sign * Infinity);
    assert.equal((await stats([high, step - sign * 2 ** 917])).sum, high);
    const tied = sign * 2 ** 53;
    assert.equal(
      (await stats([tied, sign, sign * 1e-100])).sum,
      tied + 2 * sign,
    );
    assert.equal((await stats([tied, sign])).sum, tied);
  }
});

test("a finite mean and deviation survive extreme magnitudes and intermediate overflow", async () => {
  assert.equal((await stats([-1e16, 1e16 + 2])).median, 1);
  assert.equal(
    (await stats([Number.MIN_VALUE, 2 * Number.MIN_VALUE])).median,
    2 * Number.MIN_VALUE,
  );
  for (const v of [1e308, 1e-300]) {
    const { mean, sd, median } = await stats([v, -v]);
    assert.equal(mean, 0);
    assert.equal(median, 0);
    assert.ok(Math.abs(sd / v - Math.SQRT2) < 1e-14);
  }
  const high = Number.MAX_VALUE;
  const extremes = [..."-++++--+-++----+-+"].map((s) =>
    s === "+" ? high : -high,
  );
  const frame = fromColumns({ x: extremes });
  assert.deepEqual(await frame.agg(x.stddev(0)).collect(), [{ x: high }]);
  assert.deepEqual(await frame.agg(x.stddev()).collect(), [{ x: Infinity }]);
  const overflow = await stats([high, high, -high]);
  assert.equal(overflow.sum, high);
  assert.equal(overflow.mean, high / 3);
  assert.equal((await stats([high, high])).mean, high);
  assert.equal((await stats([high, high, -high, -high])).sum, 0);
  const data = fromColumns({ x: [-1e308, 1e308] });
  assert.deepEqual(await data.agg(x.percentile(0.25)).collect(), [
    { x: -5e307 },
  ]);
});

test("empty inputs, non-finite numbers and wide integers keep their distinct semantics", async () => {
  assert.deepEqual(await stats([null, null]), {
    sum: null,
    mean: null,
    variance: null,
    sd: null,
    median: null,
  });
  const infinite = await stats([Infinity, 2, Infinity]);
  assert.equal(infinite.sum, Infinity);
  assert.equal(infinite.mean, Infinity);
  assert.equal(infinite.median, Infinity);
  assert.ok(Number.isNaN(infinite.sd));
  for (const values of [
    [Infinity, -Infinity],
    [42, NaN],
  ]) {
    const { sum, mean, variance } = await stats(values);
    assert.ok([sum, mean, variance].every(Number.isNaN));
  }
  const big = fromColumns({ x: [9007199254740993n, null, 2n] });
  assert.deepEqual(await big.agg(x.sum()).collect(), [
    { x: 9007199254740995n },
  ]);
  for (const values of [
    [1n, 2],
    [1, 2n],
  ]) {
    await assert.rejects(
      fromColumns({ x: values }).agg(x.sum()).collect(),
      /number/,
    );
  }
});
