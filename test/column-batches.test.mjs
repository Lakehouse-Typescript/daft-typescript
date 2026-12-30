import assert from "node:assert/strict";
import test from "node:test";
import { col, fromColumns, fromRows, lit, makeList } from "daft-typescript";

test("sliced scans preserve input snapshots and return independent rows and vectors", async () => {
  const source = [
    { id: 0, ["__proto__"]: 4 },
    { id: 1 },
    { id: 2, ["__proto__"]: undefined },
    { id: 3, ["__proto__"]: 7 },
    { id: 4, ["__proto__"]: 8 },
  ];
  const frame = fromRows(source);
  source[3].__proto__ = 99;
  const page = frame.offset(1).limit(3).select("__proto__", "id");
  const rows = await page.collect({ batchSize: 2 });
  assert.deepEqual(rows, [
    { ["__proto__"]: null, id: 1 },
    { ["__proto__"]: null, id: 2 },
    { ["__proto__"]: 7, id: 3 },
  ]);
  rows[2].id = 42;
  const columns = await page.toColumns({ batchSize: 1 });
  assert.deepEqual(columns, { ["__proto__"]: [null, null, 7], id: [1, 2, 3] });
  columns.__proto__[2] = -1;
  assert.deepEqual(await page.filter(col("id").gt(2)).collect(), [
    { ["__proto__"]: 7, id: 3 },
  ]);
  assert.deepEqual(await fromRows([{}, {}, {}]).offset(1).collect(), [{}, {}]);
});

test("sparse inputs, broadcasts and nullable expressions survive partial batches", async () => {
  const sparse = Array(6);
  sparse[1] = 3;
  sparse[3] = 7;
  sparse[5] = 0;
  const x = col("x");
  const values = fromColumns({
    x: sparse,
    id: new Int32Array([0, 1, 2, 3, 4, 5]),
  })
    .filter(col("id").gt(0))
    .select(
      lit(10).sub(x).alias("delta"),
      x.isNull().alias("missing"),
      x.eqNullSafe(null).alias("safe"),
      makeList(x, col("id")).alias("pair"),
    );
  for (const batchSize of [1, 2, 4, 8]) {
    assert.deepEqual(await values.toColumns({ batchSize }), {
      delta: [7, null, 3, null, 10],
      missing: [false, true, false, true, false],
      safe: [false, true, false, true, false],
      pair: [
        [3, 1],
        [null, 2],
        [7, 3],
        [null, 4],
        [0, 5],
      ],
    });
  }
});

test("single-key groups, distinct and joins retain typed and structural identities", async () => {
  const k = [-0, 0, NaN, NaN, 1, 1n, "1", false, null, "null", [1], "[1]", [1]];
  const frame = fromColumns({ k, id: k.map((_, i) => i) });
  const right = fromColumns({ k: [0, NaN, 1n, null, [1]] });
  for (const batchSize of [1, 3, 20]) {
    const options = { batchSize };
    const groups = await frame.groupBy("k").countRows().toColumns(options);
    assert.deepEqual(groups.k, [
      -0,
      NaN,
      1,
      1n,
      "1",
      false,
      null,
      "null",
      [1],
      "[1]",
    ]);
    assert.deepEqual(groups.count, [2, 2, 1, 1, 1, 1, 1, 1, 2, 1]);
    assert.deepEqual(await frame.distinct("k").select("k").toColumns(options), {
      k: groups.k,
    });
    const matched = frame.join(right, { on: "k", how: "semi" });
    assert.deepEqual(await matched.select("id").toColumns(options), {
      id: [0, 1, 2, 3, 5, 10, 12],
    });
    const rest = frame.join(right, {
      on: "k",
      how: "anti",
      nullEqualsNull: true,
    });
    assert.deepEqual(await rest.select("id").toColumns(options), {
      id: [4, 6, 7, 9, 11],
    });
  }
});

test("bounded sorts retain stable ties and payloads across heap replacements", async () => {
  const rows = Array.from({ length: 97 }, (_, id) => ({
    id,
    score: id % 7 ? (id * 11) % 9 : null,
    tag: String(id % 3),
  }));
  const sorted = fromRows(rows).sort(["score", "tag"], {
    desc: [true, false],
    nullsFirst: [false, true],
  });
  const all = await sorted.collect();
  for (const batchSize of [1, 7, 32, 128]) {
    for (const n of [1, 5, 25, 90, 100]) {
      assert.deepEqual(
        await sorted.limit(n).collect({ batchSize }),
        all.slice(0, n),
      );
    }
  }
});
