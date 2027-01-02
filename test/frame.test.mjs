import test from "node:test";
import assert from "node:assert/strict";
import { setTimeout as sleep } from "node:timers/promises";
import {
  fromRows,
  fromColumns,
  fromSource,
  range,
  col,
  coalesce,
  struct,
  udf,
  batchUdf,
  countRows,
  rowNumber,
  rank,
  denseRank,
  lag,
  lead,
  when,
  sql,
  sqlExpr,
} from "daft-typescript";

const data = fromColumns({
  k: ["a", "a", "b", null],
  x: [2, null, 4, 5],
  y: [1, 2, 3, 4],
});
test("plans stay lazy, reuse a shared expression and release sources on early return", async () => {
  let reads = 0,
    closed = 0,
    calls = 0;
  const source = fromSource(
    async function* () {
      try {
        for (let i = 0; i < 10; i++) {
          reads++;
          yield { i };
        }
      } finally {
        closed++;
      }
    },
    ["i"],
  );
  const e = col("i").map((i) => {
    calls++;
    return i * 2;
  });
  const query = source.select(e.alias("a"), e.add(1).alias("b")).limit(2);
  assert.equal(reads, 0);
  assert.match(query.explain(), /Limit 2\n  Select \[a, b\]\n    Source/);
  assert.deepEqual(await query.collect(), [
    { a: 0, b: 1 },
    { a: 2, b: 3 },
  ]);
  assert.deepEqual([reads, closed, calls], [2, 1, 2]);
  const cached = query.cache();
  await Promise.all([cached.collect(), cached.collect()]);
  assert.equal(calls, 4);
  assert.deepEqual(await data.filter(col("x").gt(100)).toColumns(), {
    k: [],
    x: [],
    y: [],
  });
});
test("column inputs snapshot values and project independent batches", async () => {
  const a = [1, undefined, 3];
  const b = new Int32Array([4, 5, 6]);
  const frame = fromColumns({ a, b, unused: [7, 8, 9] });
  a[0] = b[0] = 99;
  const projected = frame.select("b", "a");
  const parts = await Array.fromAsync(projected.intoBatches({ batchSize: 2 }));
  assert.deepEqual(parts, [
    [
      { b: 4, a: 1 },
      { b: 5, a: null },
    ],
    [{ b: 6, a: 3 }],
  ]);
  parts[0][0].b = 88;
  assert.deepEqual(await projected.limit(1).collect(), [{ b: 4, a: 1 }]);
  assert.deepEqual(await frame.filter(col("b").gt(4)).select("a").toColumns(), {
    a: [null, 3],
  });
  assert.deepEqual(
    await fromColumns({ a: [], b: [] }).select("b").toColumns(),
    { b: [] },
  );
  await assert.rejects(frame.select("missing").collect(), /Unknown column/);
});
test("zero limit does not run a row function", async () => {
  let calls = 0;
  const df = range(5).withColumn(
    "a",
    col("id").map((x) => {
      calls++;
      return x;
    }),
  );
  assert.deepEqual(await df.limit(0).collect(), []);
  assert.equal(calls, 0);
});
test("nullable expressions, names, aliases and typed casts", async () => {
  const frame = fromRows([{ a: 1, b: "23" }, { a: 2 }, { b: "bad" }]);
  assert.deepEqual(
    await frame
      .select(
        "a",
        col("b").tryCast("int").alias("n"),
        coalesce(col("b"), "x").alias("s"),
      )
      .collect(),
    [
      { a: 1, n: 23, s: "23" },
      { a: 2, n: null, s: "x" },
      { a: null, n: null, s: "bad" },
    ],
  );
  assert.deepEqual(
    await frame.withColumns({ b: col("a").add(1), a: col("b") }).head(1),
    [{ a: "23", b: 2 }],
  );
  assert.deepEqual(
    await frame.exclude("a").rename({ b: "foo" }).dropNull().toColumns(),
    { foo: ["23", "bad"] },
  );
  assert.throws(() => fromColumns({ a: [1], b: [] }), /equal lengths/);
  assert.throws(() => data.select("x", "x"), /Duplicate/);
  await assert.rejects(data.select("missing").collect(), /Unknown column/);
  await assert.rejects(data.filter(col("x")).collect(), /boolean/);
  await assert.rejects(
    frame.select(col("b").cast("int")).collect(),
    /Cannot cast/,
  );
});
test("names and structural keys round trip without collisions", async () => {
  const rows = [
    { "a.b": "x", constructor: "good", ["__proto__"]: 3 },
    Object.fromEntries([["a.b", "y"]]),
  ];
  const df = fromRows(rows);
  assert.deepEqual(await df.select("constructor", "__proto__").collect(), [
    { constructor: "good", ["__proto__"]: 3 },
    { constructor: null, ["__proto__"]: null },
  ]);
  const obj = fromColumns({
    k: [
      { x: 1, y: 2 },
      { y: 2, x: 1 },
      ["x", "y"],
      ["x,y"],
      null,
      "null",
      1,
      "1",
      1n,
      new Date(1),
      NaN,
      NaN,
    ],
  });
  assert.equal(await obj.distinct().countRows(), 10);
});
test("SQL three-valued logic and lazy CASE branches", async () => {
  const b = fromColumns({
    a: [true, false, null, null],
    b: [null, null, true, false],
  });
  assert.deepEqual(
    await b
      .select(
        col("a").and(col("b")).alias("and"),
        col("a").or(col("b")).alias("or"),
      )
      .toColumns(),
    { and: [null, false, null, false], or: [true, null, true, null] },
  );
  const parsed = when(
    col("y").lt(3),
    col("y").map((n) => {
      if (n >= 3) {
        throw Error("unused");
      }
      return n;
    }),
  ).otherwise("skip");
  assert.deepEqual(await data.select(parsed.alias("out")).toColumns(), {
    out: [1, 2, "skip", "skip"],
  });
});
test("nested list, struct, temporal and text expressions", async () => {
  const df = fromRows([
    {
      tags: ["A", "B", "A", null],
      time: "2024-02-29T23:00:00-03:00",
      s: "  好🐝  ",
    },
  ]);
  const result = await df
    .select(
      struct({
        tags: col("tags").list.distinct(),
        day: col("time").dt.day(),
        length: col("s").str.strip().str.length(),
      }).alias("s"),
      col("tags").get(-2).alias("last"),
    )
    .collect();
  assert.deepEqual(result, [
    { s: { tags: ["A", "B"], day: 1, length: 2 }, last: "A" },
  ]);
});
test("global and grouped aggregates ignore nulls and keep empty-set semantics", async () => {
  const x = col("x");
  const groups = await data
    .groupBy("k")
    .agg(x.sum().alias("s"), countRows().alias("n"), x.listAgg())
    .collect({ batchSize: 1 });
  assert.deepEqual(groups, [
    { k: "a", s: 2, n: 2, x: [2, null] },
    { k: "b", s: 4, n: 1, x: [4] },
    { k: null, s: 5, n: 1, x: [5] },
  ]);
  assert.deepEqual(
    await data
      .limit(0)
      .agg(countRows(), x.max(), x.listAgg().alias("l"))
      .collect(),
    [{ count: 0, x: null, l: [] }],
  );
  assert.deepEqual(
    await data
      .agg(
        x.median(),
        x.sum().div(x.count()).alias("avg"),
        col("y").percentile(0.25),
      )
      .collect(),
    [{ x: 4, avg: 11 / 3, y: 1.75 }],
  );
  assert.deepEqual(
    await data
      .groupBy("k")
      .agg(x.aggregate((xs) => xs.length).alias("n"))
      .sort("k")
      .toColumns(),
    { k: ["a", "b", null], n: [2, 1, 1] },
  );
});
test("ordered windows span batches, keep input order, handle ties and explicit row bounds", async () => {
  const df = fromColumns({ k: ["a", "b", "a", "a", "a"], n: [4, 5, 1, 1, 3] });
  const w = { partitionBy: "k", orderBy: "n" };
  const actual = await df
    .select(
      rowNumber().over(w),
      rank().over(w),
      denseRank().over(w),
      lag("n").over(w).alias("prev"),
      lead("n").over(w).alias("next"),
      col("n")
        .sum()
        .over({ ...w, rows: [null, 0] })
        .alias("sum"),
      col("n").mean().over(w).alias("avg"),
    )
    .toColumns({ batchSize: 1 });
  assert.deepEqual(actual, {
    row_number: [4, 1, 1, 2, 3],
    rank: [4, 1, 1, 1, 3],
    dense_rank: [3, 1, 1, 1, 2],
    prev: [3, null, null, 1, 1],
    next: [null, null, 1, 3, 4],
    sum: [9, 5, 1, 2, 5],
    avg: [2.25, 5, 2.25, 2.25, 2.25],
  });
});
test("outer join coalesces key fields, retains duplicate matches and separates nulls", async () => {
  const a = fromColumns({ k: [1, 1, null], x: [10, 20, 30] }),
    b = fromColumns({ k: [1, 1, 2, null], x: [40, 50, 60, 70] });
  const rows = await a
    .join(b, { on: "k", how: "outer", suffix: "_r" })
    .collect({ batchSize: 1 });
  assert.equal(rows.length, 7);
  assert.deepEqual(rows.slice(-3), [
    { k: null, x: 30, x_r: null },
    { k: 2, x: null, x_r: 60 },
    { k: null, x: null, x_r: 70 },
  ]);
  assert.equal(await a.join(b, { on: "k", how: "semi" }).countRows(), 2);
  assert.equal(
    await a.join(b, { on: "k", how: "anti", nullEqualsNull: true }).countRows(),
    0,
  );
  assert.equal(await a.crossJoin(b).countRows(), 12);
  assert.equal(
    await a
      .join(b.rename({ k: "key" }), { leftOn: "k", rightOn: "key" })
      .countRows(),
    4,
  );
  assert.throws(() => a.join(b, { how: "left" }), /matching/);
});
test("multi-column explode preserves empty and null lists, pivot and unpivot", async () => {
  const df = fromRows([
    { id: 1, a: [1, 2], b: ["r", "b"] },
    { id: 2, a: [], b: null },
  ]);
  assert.deepEqual(
    await df.explode(["a", "b"], { indexColumn: "i" }).collect(),
    [
      { id: 1, a: 1, b: "r", i: 0 },
      { id: 1, a: 2, b: "b", i: 1 },
      { id: 2, a: null, b: null, i: null },
    ],
  );
  assert.equal(
    await df.explode("a", { ignoreEmptyAndNull: true }).countRows(),
    2,
  );
  await assert.rejects(
    fromRows([{ a: [1], b: [] }])
      .explode(["a", "b"])
      .collect(),
    /matching/,
  );
  const wide = fromRows([
    { id: 1, a: 1, b: 2 },
    { id: 2, a: 3, b: 4 },
  ]);
  assert.deepEqual(
    await wide.unpivot("id").pivot("id", "variable", "value").collect(),
    await wide.collect(),
  );
});
test("matching concatenations stream until the requested row and close each source", async () => {
  for (const method of ["concat", "unionAll", "unionAllByName"]) {
    const events = [];
    const source = (id) =>
      fromSource(
        function* () {
          try {
            for (let i = 0; i < 3; i++) {
              events.push(id + i);
              yield { id, i };
            }
          } finally {
            events.push("close " + id);
          }
        },
        ["id", "i"],
      );
    const combined = source("a")[method](source("b"));
    assert.deepEqual(await combined.columnNames(), ["id", "i"]);
    assert.deepEqual(events, []);
    assert.deepEqual(await combined.limit(2).toColumns(), {
      id: ["a", "a"],
      i: [0, 1],
    });
    assert.deepEqual(events, ["a0", "a1", "close a"]);
    events.length = 0;
    assert.deepEqual(
      await combined.limit(4).select("i").toColumns({ batchSize: 1 }),
      { i: [0, 1, 2, 0] },
    );
    assert.deepEqual(events, ["a0", "a1", "a2", "close a", "b0", "close b"]);
  }
  await assert.rejects(
    fromRows([{ i: 1 }])
      .concat(fromRows([{ j: 2 }]))
      .limit(1)
      .collect(),
    /identical column/,
  );
});

test("multiset and by-name unions preserve the correct duplicates", async () => {
  const a = fromColumns({ n: [1, 1, 1, 2] }),
    b = fromColumns({ n: [1, 1, 3] });
  assert.deepEqual(await a.exceptAll(b).toColumns(), { n: [1, 2] });
  assert.deepEqual(await a.intersectAll(b).toColumns(), { n: [1, 1] });
  assert.deepEqual(await a.intersect(b).toColumns(), { n: [1] });
  assert.deepEqual(await a.union(b).toColumns(), { n: [1, 2, 3] });
  assert.equal(await a.unionAll(b).countRows(), 7);
  assert.deepEqual(
    await a
      .limit(1)
      .unionByName(fromRows([{ m: 2 }]))
      .collect(),
    [
      { n: 1, m: null },
      { n: null, m: 2 },
    ],
  );
});
test("concurrent scalar and batch functions bound work, hold order and validate cardinality", async () => {
  let active = 0,
    peak = 0;
  const e = col("id").map(
    async (n) => {
      active++;
      peak = Math.max(peak, active);
      await sleep(5 - n);
      active--;
      return 2 * n;
    },
    { concurrency: 2 },
  );
  assert.deepEqual(await range(5).select(e).toColumns(), {
    id: [0, 2, 4, 6, 8],
  });
  assert.equal(peak, 2);
  const fn = udf((x, y) => x + y, { name: "added" });
  assert.deepEqual(await data.select(fn(col("x"), col("y"))).toColumns(), {
    added: [3, null, 7, 9],
  });
  const bad = batchUdf(() => [], { onError: "null" });
  await assert.rejects(data.select(bad(col("x"))).collect(), /returned 0/);
  const query = range(6).mapBatches(
    async (rows) => {
      await sleep(6 - rows[0].id);
      return rows.reverse();
    },
    { batchSize: 2, concurrency: 3 },
  );
  assert.deepEqual(await query.toColumns(), { id: [1, 0, 3, 2, 5, 4] });
});
test("ranges stream exact batches across empty, descending and large bounds", async () => {
  const descending = range(8, -2, -2, "v");
  const chunks = [];
  for await (const b of descending.intoBatches({ batchSize: 2 })) {
    chunks.push(b);
  }
  assert.deepEqual(chunks, [
    [{ v: 8 }, { v: 6 }],
    [{ v: 4 }, { v: 2 }],
    [{ v: 0 }],
  ]);
  assert.deepEqual(await descending.offset(3).limit(1).collect(), [{ v: 2 }]);
  assert.deepEqual(await range(3, 3, -1, "v").toColumns(), { v: [] });
  assert.deepEqual(await range(10, 3, 1).toColumns(), { id: [] });
  assert.deepEqual(await range(Number.MAX_SAFE_INTEGER).limit(2).toColumns(), {
    id: [0, 1],
  });
  assert.deepEqual(await range(1, 3, 1, "__proto__").collect(), [
    { ["__proto__"]: 1 },
    { ["__proto__"]: 2 },
  ]);
  assert.throws(() => range(1, 2, 1, ""), /nonempty/);
});
test("batch projections preserve nulls, column order and fresh row objects", async () => {
  const input = fromColumns({
    a: [10, 20, 30],
    ["__proto__"]: [2, undefined, 3],
    constructor: [5, 6, 7],
  });
  const query = input
    .withColumns({ a: col("a").add(1), v: col("__proto__").fillNull(99) })
    .select("constructor", "v", "__proto__", "a");
  const rows = await query.collect({ batchSize: 2 });
  assert.deepEqual(Object.keys(rows[0]), [
    "constructor",
    "v",
    "__proto__",
    "a",
  ]);
  assert.deepEqual(rows, [
    { constructor: 5, v: 2, ["__proto__"]: 2, a: 11 },
    { constructor: 6, v: 99, ["__proto__"]: null, a: 21 },
    { constructor: 7, v: 3, ["__proto__"]: 3, a: 31 },
  ]);
  rows[0].a = 0;
  assert.equal((await query.collect())[0].a, 11);
});
test("cancellation and cache retry", async () => {
  let attempts = 0;
  const df = fromSource(function* () {
    if (++attempts === 1) {
      throw Error("transient");
    }
    yield { x: 1 };
  }).cache();
  await assert.rejects(df.collect(), /transient/);
  assert.deepEqual(await df.collect(), [{ x: 1 }]);
  const ctl = new AbortController();
  const iter = range(10).iterRows({ batchSize: 1, signal: ctl.signal });
  await iter.next();
  ctl.abort();
  await assert.rejects(iter.next(), { name: "AbortError" });
});
test("SQL compiles to the same plan for joins, aggregates and CASE", async () => {
  const dims = fromRows([
    { k: "a", group: "x" },
    { k: "b", group: "y" },
  ]);
  const query = sql(
    "SELECT k, SUM(x * 2) AS total, COUNT(*) AS n FROM d LEFT JOIN dims USING (k) WHERE y BETWEEN 1 AND 3 GROUP BY k ORDER BY total DESC NULLS LAST LIMIT 2",
    { d: data, dims },
  );
  assert.deepEqual(await query.collect(), [
    { k: "b", total: 8, n: 1 },
    { k: "a", total: 4, n: 2 },
  ]);
  assert.deepEqual(
    await data
      .select(sqlExpr("CASE WHEN x IS NULL THEN 0 ELSE x END AS n"))
      .toColumns(),
    { n: [2, 0, 4, 5] },
  );
  assert.throws(() => sql("DELETE FROM d", { d: data }), /SELECT/);
  assert.throws(() => sql("SELECT * FROM missing"), /Unknown table/);
  assert.throws(() => sql("SELECT 1; SELECT 2"), /single/);
});
test("projection prunes unused calls and still resolves overwritten columns", async () => {
  let calls = 0;
  const lazy = range(10).withColumn(
    "expensive",
    col("id").map(() => {
      calls++;
      throw Error("unused");
    }),
  );
  assert.deepEqual(await lazy.columnNames(), ["id", "expensive"]);
  assert.deepEqual(await lazy.select("id").limit(2).collect(), [
    { id: 0 },
    { id: 1 },
  ]);
  assert.equal(calls, 0);
  assert.deepEqual(
    await data.withColumn("x", col("x").fillNull(0)).select("x").toColumns(),
    { x: [2, 0, 4, 5] },
  );
  assert.deepEqual(
    await data.select("*", col("x").alias("z")).select("z").toColumns(),
    { z: [2, null, 4, 5] },
  );
  assert.deepEqual(await data.select("x", "k").select("k").toColumns(), {
    k: ["a", "a", "b", null],
  });
  await assert.rejects(
    data.select("x").select("y").collect(),
    /Unknown column/,
  );
});
test("as-of joins search unsorted partitions with directional ties, nulls and tolerance", async () => {
  const l = fromColumns({
    k: ["a", "a", "a", "b", null, "a"],
    ts: [1, 3, 6, 9, 3, null],
  });
  const r = fromColumns({
    k: ["a", "a", "a", "b", null],
    ts: [2, 1, 4, 10, 1],
    x: [12, 11, 13, 14, 15],
  });
  const lookup = async (strategy, tolerance) =>
    (
      await l
        .joinAsof(r, { on: "ts", by: "k", strategy, tolerance })
        .toColumns({ batchSize: 2 })
    ).x;
  assert.deepEqual(await lookup("nearest"), [11, 13, 13, 14, null, null]);
  assert.deepEqual(await lookup("backward"), [11, 12, 13, null, null, null]);
  assert.deepEqual(await lookup("forward"), [11, 13, null, 14, null, null]);
  assert.deepEqual(await lookup("backward", 1), [
    11,
    12,
    null,
    null,
    null,
    null,
  ]);
  const r2 = fromRows([{ when: new Date(1000), z: "ok" }]);
  assert.deepEqual(
    (
      await fromRows([{ t: new Date(1100) }])
        .joinAsof(r2, { leftOn: "t", rightOn: "when" })
        .collect()
    )[0].z,
    "ok",
  );
});
test("summaries describe scalar statistics and null counts", async () => {
  assert.deepEqual((await data.describe().collect())[0], {
    column_name: "k",
    type: "string",
  });
  assert.deepEqual((await data.summarize().collect())[1], {
    column: "x",
    type: "int",
    min: 2,
    max: 5,
    count: 3,
    count_nulls: 1,
    count_distinct: 3,
  });
});
test("bounded multi-key sort keeps stable ties and agrees with full sorting across batches", async () => {
  const source = range(123).withColumns({
    k: col("id").map((n) => (n % 7 ? n % 4 : null)),
    j: col("id").mod(3),
  });
  for (const desc of [
    [true, false],
    [false, true],
  ]) {
    for (const nullsFirst of [false, true]) {
      const plan = source.sort(["k", "j"], { desc, nullsFirst });
      const all = await plan.collect();
      for (const n of [1, 2, 8, 20, 101, 155]) {
        const top = plan.limit(n);
        assert.match(top.explain(), /Top /);
        assert.deepEqual(await top.collect({ batchSize: 9 }), all.slice(0, n));
      }
    }
  }
});
test("a global sort respects subsequent batch bounds and projections across filters", async () => {
  let peak = 0;
  const df = range(300)
    .sort("id", true)
    .mapBatches(
      (rows) => {
        peak = Math.max(peak, rows.length);
        return rows;
      },
      { batchSize: 13 },
    );
  assert.equal(await df.countRows(), 300);
  assert.equal(peak, 13);
  const projected = range(3)
    .withColumn(
      "unused",
      col("id").map(() => {
        throw Error("unused");
      }),
    )
    .filter(col("id").gt(0))
    .select("id");
  assert.deepEqual(await projected.toColumns(), { id: [1, 2] });
});
test("implicit group reductions use non-key fields and stream schema discovery once", async () => {
  assert.deepEqual(await data.groupBy("k").count().toColumns(), {
    k: ["a", "b", null],
    x: [1, 1, 1],
    y: [2, 1, 1],
  });
  assert.deepEqual(await data.groupBy("k").countRows().toColumns(), {
    k: ["a", "b", null],
    count: [2, 1, 1],
  });
  let scans = 0;
  const input = fromSource(function* () {
    scans++;
    yield { k: "a", x: 1 };
    yield { k: "a", x: 2 };
    yield { k: "b", x: null };
  });
  assert.deepEqual(await input.groupBy("k").sum().toColumns({ batchSize: 1 }), {
    k: ["a", "b"],
    x: [3, null],
  });
  assert.equal(scans, 1);
  assert.deepEqual(await data.select("x", "y").sum().toColumns(), {
    x: [11],
    y: [10],
  });
});

test("scalar and batch functions can handle nulls explicitly", async () => {
  const frame = fromRows([{ price: 2 }, { price: null }]);
  const price = frame.col("price");
  const format = (n) => (n === null ? "missing" : n.toFixed(2));
  const batch = (values) => values.map(format);
  const options = { skipNulls: false };
  for (const expr of [
    price.map(format, options),
    price.mapBatches(batch, options),
    udf(format, options)(price),
    batchUdf(batch, options)(price),
  ]) {
    assert.deepEqual(await frame.select(expr.alias("v")).toColumns(), {
      v: ["2.00", "missing"],
    });
  }
  assert.deepEqual(await frame.select(price.map(format)).toColumns(), {
    price: ["2.00", null],
  });
});

test("aggregate callbacks can mutate their copy and retain null positions", async () => {
  const frame = fromRows([{ v: 1 }, { v: null }, { v: 3 }]);
  const v = frame.col("v");
  const rows = await frame
    .select(
      v.aggregate((xs) => xs.pop()).alias("last"),
      v.aggregate((xs) => xs.reverse()).alias("reversed"),
      v.aggregate((xs) => xs).alias("original"),
    )
    .collect();
  assert.deepEqual(rows, [
    { last: 3, reversed: [3, null, 1], original: [1, null, 3] },
  ]);
});
