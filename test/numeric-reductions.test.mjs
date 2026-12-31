import assert from "node:assert/strict";
import test from "node:test";
import { col, fromColumns, fromSource, sql } from "daft-typescript";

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

test("exact percentiles consume projected inputs as each batch arrives", async () => {
  for (const grouped of [false, true]) {
    const seen = [];
    const source = fromSource(function* () {
      yield { k: "a", x: 9 };
      yield { k: "b", x: null };
      assert.deepEqual(seen, [9]);
      yield { k: "a", x: 1 };
      yield { k: "a", x: 5 };
    });
    const v = x.apply((value) => {
      seen.push(value);
      return value;
    });
    const query = (grouped ? source.groupBy("k") : source).agg(
      v.percentile(0.25).alias("p25"),
      v.median().alias("median"),
      v.percentile(0.75).alias("p75"),
    );
    const row = { p25: 3, median: 5, p75: 7 };
    const empty = { p25: null, median: null, p75: null };
    assert.deepEqual(
      await query.collect({ batchSize: 2 }),
      grouped
        ? [
            { k: "a", ...row },
            { k: "b", ...empty },
          ]
        : [row],
    );
    assert.deepEqual(seen, [9, 1, 5]);
  }
});

test("median and percentile ranks match a stable sort without reordering input", async () => {
  const values = Array.from({ length: 1025 }, (_, i) => (i * 197) % 1025);
  const fractions = [0, 0.125, 0.375, 0.5, 0.875, 0.95, 1];
  for (const numbers of [
    values,
    values.slice(1),
    values.map((n) => (n % 9) - 4),
    values.map((n) => (n % 5 ? 0 : -0)),
    values.map((n) => (n % 4 ? n : NaN)),
    values.map((n) => (n % 3 ? Infinity : -Infinity)),
    values.toSorted((a, b) => b - a),
  ]) {
    const sorted = numbers.toSorted((a, b) => {
      if (Number.isNaN(a) || Number.isNaN(b)) {
        return Number(Number.isNaN(a)) - Number(Number.isNaN(b));
      }
      return a - b;
    });
    const data = fromColumns({ x: numbers });
    const [row] = await data
      .agg(
        x.listAgg().alias("input"),
        x.median().alias("median"),
        ...fractions.map((f, i) => x.percentile(f).alias("p" + i)),
      )
      .collect({ batchSize: 31 });
    assert.deepEqual(row.input, numbers);
    assert.equal(row.median, row.p3);
    for (const [i, fraction] of fractions.entries()) {
      const pos = fraction * (numbers.length - 1);
      const a = sorted[Math.floor(pos)],
        b = sorted[Math.ceil(pos)];
      const expected = a === b ? a : a + (b - a) * (pos % 1);
      assert.equal(row["p" + i], expected);
    }
  }
});

test("percentiles validate empty inputs and values at the endpoints", async () => {
  const empty = fromColumns({ x: [] });
  assert.deepEqual(await empty.agg(x.percentile(0.1)).collect(), [{ x: null }]);
  for (const fraction of [-1, NaN, 1.01, undefined]) {
    const invalid = empty.agg(x.percentile(fraction));
    await assert.rejects(invalid.collect(), /Percentile/);
  }
  for (const fraction of [0, 0.5, 1]) {
    await assert.rejects(
      fromColumns({ x: [1, "bad", 3] })
        .agg(x.percentile(fraction))
        .collect(),
      /Expected a number/,
    );
  }
});
