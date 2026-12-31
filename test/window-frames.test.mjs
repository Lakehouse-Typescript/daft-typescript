import test from "node:test";
import assert from "node:assert/strict";
import {
  aggregate,
  col,
  countRows,
  fromColumns,
  lag,
  lead,
  range,
  rowNumber,
} from "daft-typescript";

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
    x.anyValue(),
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

test("moving values and booleans track nulls and expired rows in each partition", async () => {
  const partitions = [
    [null, false, true, true, null, null, null, false],
    [true, null, false, false, null, true, null, null],
  ];
  // Interleave both partitions in reverse time order across batch boundaries.
  const t = partitions[0].flatMap((_, i) => [i, i]).reverse();
  const g = t.map((_, i) => i % 2);
  const x = t.map((time, i) => partitions[g[i]][time]);
  const data = fromColumns({ x, g, t });
  const ops = ["first", "last", "anyValue", "boolAnd", "boolOr"];
  for (const rows of [
    [-2, 0],
    [-3, -1],
    [1, 2],
    [2, null],
  ]) {
    const spec = { rows, partitionBy: "g", orderBy: "t" };
    const expected = t.map((time, i) => {
      const start = Math.max(0, time + rows[0]);
      const end = rows[1] == null ? undefined : Math.max(0, time + rows[1] + 1);
      const frame = partitions[g[i]].slice(start, end);
      const valid = frame.filter((v) => v != null);
      return {
        first: frame[0] ?? null,
        last: frame.at(-1) ?? null,
        anyValue: valid[0] ?? null,
        boolAnd: valid.length ? valid.every(Boolean) : null,
        boolOr: valid.length ? valid.some(Boolean) : null,
      };
    });
    const result = await data
      .select(ops.map((op) => aggregate(op, "x").over(spec).alias(op)))
      .collect({ batchSize: 3 });
    assert.deepEqual(result, expected, JSON.stringify(rows));
  }
});

test("moving booleans validate every included value and skip unused rows", async () => {
  for (const op of ["boolAnd", "boolOr"]) {
    const x = aggregate(op, "x");
    const decisive = op === "boolOr";
    const data = fromColumns({ x: ["unused", decisive, null] });
    assert.deepEqual(await data.select(x.over({ rows: [1, 2] })).toColumns(), {
      x: [decisive, null, null],
    });
    const bad = fromColumns({ x: [decisive, "bad"] });
    await assert.rejects(
      bad.select(x.over({ rows: [-1, 0] })).collect(),
      /boolean predicate/,
    );
  }
});

test("moving totals recover finite terms as extreme values leave the frame", async () => {
  const high = Number.MAX_VALUE;
  const values = [
    high,
    high,
    Number.MIN_VALUE,
    -high,
    -high,
    null,
    null,
    null,
    1e16,
    1,
    -1e16,
    0.1,
    0.2,
    0.3,
    Infinity,
    Infinity,
    -Infinity,
    4,
    NaN,
    NaN,
    2,
    null,
    3,
  ];
  const data = fromColumns({ x: values });
  const x = col("x");
  const stats = [x.sum().alias("total"), x.mean().alias("avg")];
  for (const rows of [
    [-2, 0],
    [-4, 1],
    [1, null],
  ]) {
    const expected = [];
    for (let i = 0; i < values.length; i++) {
      const start = Math.max(0, i + rows[0]);
      const end = rows[1] == null ? values.length : i + rows[1] + 1;
      const frame = fromColumns({ x: values.slice(start, end) });
      expected.push(...(await frame.agg(stats).collect()));
    }
    assert.deepEqual(
      await data
        .select(stats.map((e) => e.over({ rows })))
        .collect({ batchSize: 2 }),
      expected,
    );
  }
});

test("moving sums enforce numeric types only within the active frame", async () => {
  const x = col("x");
  const w = { rows: [-1, 0] };
  const wide = 9007199254740993n;
  const data = fromColumns({ x: [wide, 2n, -2n, null, 3, null, 4n] });
  assert.deepEqual(await data.select(x.sum().over(w)).toColumns(), {
    x: [wide, wide + 2n, 0n, -2n, 3, 3, 4n],
  });
  await assert.rejects(data.select(x.mean().over(w)).collect(), /number/);
  for (const values of [
    [1n, 2],
    [1, 2n],
  ]) {
    await assert.rejects(
      fromColumns({ x: values }).select(x.sum().over(w)).collect(),
      /number/,
    );
  }
  const future = fromColumns({ x: ["unused", 3, 7] });
  for (const expr of [x.sum(), x.mean()]) {
    assert.deepEqual(
      await future.select(expr.over({ rows: [1, 1] })).toColumns(),
      { x: [3, 7, null] },
    );
    await assert.rejects(future.select(expr.over(w)).collect(), /number/);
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

test("lag and lead preserve the input window's own partitions and order", async () => {
  const data = fromColumns({ g: ["a", "b", "a", "b"], t: [3, 2, 1, 4] });
  const position = rowNumber().over({ orderBy: "t" });
  const group = { partitionBy: "g", orderBy: "t" };
  const shifts = (input) => [
    lag(input).over(group).alias("prev"),
    lead(input).over(group).alias("next"),
  ];
  const inline = data.select(shifts(position));
  const staged = data.withColumn("n", position).select(shifts("n"));
  for (const batchSize of [1, 2, 8]) {
    const expected = await staged.toColumns({ batchSize });
    assert.deepEqual(expected, {
      prev: [1, null, null, 2],
      next: [null, 4, 3, null],
    });
    assert.deepEqual(await inline.toColumns({ batchSize }), expected);
  }
});

test("rolling extrema keep the first tie and counts use distinct key identity", async () => {
  const values = [1n, 1, -0, 0, null, NaN, NaN, 2n];
  const x = col("x");
  const w = { rows: [-1, 1] };
  const query = fromColumns({ x: values }).select(
    x.min().over(w).alias("min"),
    x.max().over(w).alias("max"),
    x.count().over(w).alias("count"),
    x.countDistinct().over(w).alias("unique"),
  );
  assert.deepEqual(await query.toColumns({ batchSize: 2 }), {
    min: [1n, -0, -0, -0, 0, NaN, 2n, 2n],
    max: [1n, 1n, 1, -0, NaN, NaN, NaN, NaN],
    count: [2, 3, 3, 2, 2, 2, 3, 2],
    unique: [2, 3, 2, 1, 2, 1, 2, 2],
  });
});

test("rolling distinct counts expire the last equal key per partition", async () => {
  const data = fromColumns({
    g: ["a", "b", "a", "b", "a", "a", "a"],
    x: [{ a: 1, b: 2 }, null, { b: 2, a: 1 }, null, {}, {}, null],
  });
  const w = { partitionBy: "g", rows: [-1, 0] };
  const result = await data
    .select(col("x").countDistinct().over(w))
    .toColumns({ batchSize: 1 });
  assert.deepEqual(result.x, [1, 0, 1, 0, 2, 1, 1]);
});

test("moving sets keep first-key order and the latest equal value per frame", async () => {
  const first = { a: 1, b: 2 },
    last = { b: 2, a: 1 };
  const groups = [
    [first, "b", last, "c", "b", last, null, null, null, null],
    [1, 1n, -0, 0, NaN, NaN, 1n, null, -0, 1],
  ];
  const t = groups[0].flatMap((_, i) => [i, i]).reverse();
  const g = t.map((_, i) => i % 2);
  const x = t.map((time, i) => groups[g[i]][time]);
  const data = fromColumns({ x, g, t });
  const sets = col("x").setAgg();
  for (const rows of [
    [-3, 0],
    [-4, -1],
    [1, 3],
    [2, null],
    [0, 0],
  ]) {
    const spec = { rows, partitionBy: "g", orderBy: "t" };
    const result = await data
      .select(sets.over(spec))
      .toColumns({ batchSize: 3 });
    for (const [i, time] of t.entries()) {
      const start = Math.max(0, time + rows[0]);
      const end = rows[1] == null ? undefined : Math.max(0, time + rows[1] + 1);
      const frame = fromColumns({ x: groups[g[i]].slice(start, end) });
      const [expected] = await frame.agg(sets).collect();
      assert.deepEqual(result.x[i], expected.x);
      expected.x.forEach((value, j) => assert.equal(result.x[i][j], value));
    }
  }
});

test("moving sets only read keys inside the frame and return independent arrays", async () => {
  const data = fromColumns({ x: [new Map(), 1, 1, null] });
  const sets = col("x").setAgg();
  const { x } = await data.select(sets.over({ rows: [1, 2] })).toColumns();
  assert.deepEqual(x, [[1], [1], [], []]);
  assert.notEqual(x[0], x[1]);
  assert.notEqual(x[2], x[3]);
  await assert.rejects(
    data.select(sets.over({ rows: [-1, 0] })).collect(),
    /scalar, list or struct key/,
  );
});

test("wide moving sets read duplicate keys once as they arrive", async () => {
  let reads = 0;
  class Stamp extends Date {
    getTime() {
      reads++;
      return super.getTime();
    }
  }
  const x = Array.from({ length: 512 }, (_, i) => new Stamp(i % 5));
  const sets = col("x")
    .setAgg()
    .over({ rows: [-127, 0] });
  const result = await fromColumns({ x }).select(sets).toColumns();
  assert.equal(reads, x.length);
  // The final frame starts at row 384, whose timestamp is 4.
  assert.deepEqual(result.x.at(-1).map(Number), [4, 0, 1, 2, 3]);
});

test("rolling minima avoid comparing unrelated nested fields", async () => {
  const data = fromColumns({ x: [[0], [1, "x"], [1, 2]] });
  const result = await data
    .select(
      col("x")
        .min()
        .over({ rows: [-2, 0] }),
    )
    .toColumns();
  assert.deepEqual(result.x, [[0], [0], [0]]);
});

test("wide moving windows do linear work on ordered values", async () => {
  let reads = 0;
  class Stamp extends Date {
    getTime() {
      reads++;
      return super.getTime();
    }
  }
  const n = 512;
  const data = fromColumns({
    x: Array.from({ length: n }, (_, i) => new Stamp(i)),
  });
  const x = col("x");
  const w = { rows: [-127, 0] };
  const result = await data
    .select(
      x.min().over(w).alias("min"),
      x.max().over(w).alias("max"),
      x.countDistinct().over(w).alias("unique"),
    )
    .toColumns();
  assert.ok(reads <= 16 * n, `read ${reads} timestamps for ${n} rows`);
  assert.equal(result.min.at(-1).getTime(), n - 128);
  assert.equal(result.max.at(-1).getTime(), n - 1);
  assert.equal(result.unique.at(-1), 128);
});
