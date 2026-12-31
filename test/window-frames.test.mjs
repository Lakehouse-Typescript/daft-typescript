import test from "node:test";
import assert from "node:assert/strict";
import { col, countRows, fromColumns, lag, range } from "daft-typescript";

test("overlapping windows share row inputs across partitions, shifts and custom reductions", async () => {
  const data = fromColumns({
    k: ["a", "b", "a", "a", "b"],
    t: [3, 1, 2, 1, 2],
    n: [30, 4, 20, 10, 5],
  });
  const w = { partitionBy: "k", orderBy: "t", rows: [-1, 1] };
  for (const batchSize of [1, 3, 20]) {
    const calls = [];
    const x = col("n").map((n) => {
      calls.push(n);
      return n;
    });
    assert.deepEqual(
      await data
        .select(
          x,
          x.sum().over(w).alias("sum"),
          x.sum().add(1).over(w).alias("extra"),
          x
            .aggregate((v) => v.join(","))
            .over(w)
            .alias("members"),
          lag(x).over(w).alias("prev"),
        )
        .toColumns({ batchSize }),
      {
        n: [30, 4, 20, 10, 5],
        sum: [50, 9, 60, 30, 9],
        extra: [51, 10, 61, 31, 10],
        members: ["20,30", "4,5", "10,20,30", "10,20", "4,5"],
        prev: [20, null, 10, null, 4],
      },
    );
    assert.deepEqual(
      calls.sort((a, b) => a - b),
      [4, 5, 10, 20, 30],
    );
  }
});

test("each clipped window agrees with reducing its own slice", async () => {
  const values = [null, 1e16, 1, -1e16, null, 0, 1, 1, -2];
  const x = col("x");
  const expressions = [
    x.count(),
    countRows(),
    x.first(),
    x.last(),
    x.sum(),
    x.mean(),
    x.stddev(),
    x.min(),
    x.max(),
    x.countDistinct(),
    x.listAgg(),
    x.setAgg(),
    x.median(),
  ].map((e, i) => e.alias("v" + i));
  const data = fromColumns({ x: values });
  for (const rows of [
    [null, null],
    [null, -2],
    [null, 0],
    [null, 2],
    [-2, -1],
    [-2, 2],
    [0, 0],
    [1, 3],
    [3, null],
    [20, 30],
  ]) {
    const expected = [];
    for (let i = 0; i < values.length; i++) {
      const start = rows[0] == null ? 0 : Math.max(0, i + rows[0]);
      const end =
        rows[1] == null ? values.length : Math.max(0, i + rows[1] + 1);
      const frame = fromColumns({ x: values.slice(start, end) });
      expected.push(...(await frame.agg(expressions).collect()));
    }
    assert.deepEqual(
      await data
        .select(expressions.map((e) => e.over({ rows })))
        .collect({ batchSize: 2 }),
      expected,
      JSON.stringify(rows),
    );
  }
});

test("running frames retain independent list results and validate row bounds", async () => {
  const x = col("id");
  for (const rows of [[], [1], [0, 1, 2], [undefined, 1], [0.5, 1], [2, 1]]) {
    assert.throws(() => x.sum().over({ rows }), /window bounds/);
  }
  const { id } = await range(4)
    .select(x.listAgg().over({ rows: [null, -1] }))
    .toColumns();
  assert.deepEqual(id, [[], [0], [0, 1], [0, 1, 2]]);
});

test("rolling percentiles match stable slice reductions across ordered partitions", async () => {
  const special = [
    null,
    -0,
    0,
    -0,
    Infinity,
    NaN,
    5,
    5,
    -Infinity,
    Number.MAX_VALUE,
    Number.MIN_VALUE,
    -Number.MAX_VALUE,
  ];
  const t = Array.from({ length: 240 }, (_, i) => i);
  const k = t.map((i) => i % 2);
  const x = t.map((i) =>
    i % 2 ? special[(i >> 1) % special.length] : (i * 13) % 29,
  );
  const data = fromColumns({ x, t, k });
  const v = col("x");
  const stats = [
    v.median().alias("m"),
    v.percentile(0).alias("p0"),
    v.percentile(0.5).alias("p50"),
    v.percentile(0.95).alias("p95"),
    v.percentile(1).alias("p100"),
  ];
  const partitions = [0, 1].map((key) =>
    x.filter((_, i) => k[i] === key).reverse(),
  );
  for (const rows of [
    [-2, 1],
    [-40, 4],
    [null, -1],
    [1, null],
  ]) {
    const spec = { rows, partitionBy: "k", orderBy: "t", desc: true };
    const expected = [];
    for (const i of t) {
      const partition = partitions[k[i]];
      const j = partition.length - 1 - Math.floor(i / 2);
      const start = rows[0] == null ? 0 : Math.max(0, j + rows[0]);
      const end = rows[1] == null ? partition.length : j + rows[1] + 1;
      const frame = fromColumns({ x: partition.slice(start, end) });
      expected.push(...(await frame.agg(stats).collect()));
    }
    assert.deepEqual(
      await data
        .select(stats.map((e) => e.over(spec)))
        .collect({ batchSize: 7 }),
      expected,
      JSON.stringify(rows),
    );
  }
});

test("percentile windows only validate values inside a frame", async () => {
  const v = col("x");
  for (const e of [v.median(), v.percentile(0.75)]) {
    const past = fromColumns({ x: [1, null, 3, "unused"] });
    const future = fromColumns({ x: ["unused", 1, null, 3] });
    assert.deepEqual(
      await past.select(e.over({ rows: [-1, -1] })).toColumns(),
      {
        x: [null, 1, null, 3],
      },
    );
    assert.deepEqual(
      await future.select(e.over({ rows: [1, 1] })).toColumns(),
      {
        x: [1, null, 3, null],
      },
    );
    await assert.rejects(
      past.select(e.over({ rows: [-1, 0] })).collect(),
      /Expected a number/,
    );
  }
  for (const fraction of [-0.1, NaN, 1.1]) {
    const p = v.percentile(fraction).over({ rows: [2, 3] });
    await assert.rejects(
      fromColumns({ x: [null] })
        .select(p)
        .collect(),
      /Percentile/,
    );
  }
});
