import assert from "node:assert/strict";
import test from "node:test";
import {
  col,
  fromColumns,
  fromRows,
  fromSource,
  sql,
  sqlExpr,
} from "daft-typescript";

const wide = 2n ** 53n;

test("JOIN USING matches numeric keys, preserves duplicate matches and keeps nulls apart", async () => {
  const a = fromColumns({
    id: [1n, 1, Number(wide), wide + 1n, null],
    shop: [3, 3n, 4, 4, 5],
    sale: ["a", "b", "c", "d", "e"],
  });
  const b = fromColumns({
    id: [1, 1n, wide, 1n, null],
    shop: [3n, 3, 4n, 4n, 5n],
    note: ["f", "g", "h", "i", "j"],
  });
  const matches = [
    { id: 1n, shop: 3, sale: "a", note: "f" },
    { id: 1n, shop: 3, sale: "a", note: "g" },
    { id: 1, shop: 3n, sale: "b", note: "f" },
    { id: 1, shop: 3n, sale: "b", note: "g" },
    { id: Number(wide), shop: 4, sale: "c", note: "h" },
  ];
  const left = [
    { id: wide + 1n, shop: 4, sale: "d", note: null },
    { id: null, shop: 5, sale: "e", note: null },
  ];
  const right = [
    { id: 1n, shop: 4n, sale: null, note: "i" },
    { id: null, shop: 5n, sale: null, note: "j" },
  ];
  for (const [kind, extra] of [
    ["INNER", []],
    ["LEFT", left],
    ["RIGHT", right],
    ["FULL", [...left, ...right]],
  ]) {
    const report = sql(`SELECT * FROM a ${kind} JOIN b USING (id, shop)`, {
      a,
      b,
    });
    for (const batchSize of [1, 3, 64]) {
      assert.deepEqual(
        await report.collect({ batchSize }),
        [...matches, ...extra],
        kind,
      );
    }
  }
});

test("grouping and distinct counts use exact numeric equality and retain the first key", async () => {
  const values = [
    7n,
    7,
    Number(wide),
    wide,
    wide + 1n,
    -0,
    0n,
    0.5,
    "7",
    Number.MAX_VALUE,
    BigInt(Number.MAX_VALUE),
    10n ** 400n,
    Infinity,
    NaN,
    NaN,
    null,
    null,
  ];
  const data = fromColumns({ id: values });
  const expected = [
    [7n, 2],
    [Number(wide), 2],
    [wide + 1n, 1],
    [-0, 2],
    [0.5, 1],
    ["7", 1],
    [Number.MAX_VALUE, 2],
    [10n ** 400n, 1],
    [Infinity, 1],
    [NaN, 2],
    [null, 2],
  ];
  const grouped = sql("SELECT id, COUNT(*) AS n FROM data GROUP BY id", {
    data,
  });
  const distinct = sql("SELECT DISTINCT id AS k FROM data", { data });
  for (const batchSize of [1, 4, 64]) {
    assert.deepEqual(
      await grouped.collect({ batchSize }),
      expected.map(([id, n]) => ({ id, n })),
    );
    assert.deepEqual(
      await distinct.collect({ batchSize }),
      expected.map(([k]) => ({ k })),
    );
    assert.deepEqual(
      await data.agg(sqlExpr("COUNT(DISTINCT id) AS n")).collect({ batchSize }),
      [{ n: expected.length - 1 }],
    );
  }
});

test("compound groups share distinct counts in HAVING and ordering", async () => {
  const data = fromColumns({
    id: [1, 1n, 1n, 1, 1n],
    store: [2n, 2, 2n, 3, 3n],
    sku: [4, 4n, null, wide, wide + 1n],
  });
  const report = sql(
    `SELECT id, store, COUNT(DISTINCT sku) AS n FROM data
    GROUP BY id, store HAVING COUNT(DISTINCT sku) > 1 ORDER BY n`,
    { data },
  );
  assert.deepEqual(await report.collect({ batchSize: 1 }), [
    { id: 1, store: 3, n: 2 },
  ]);
});

test("wildcards, computed outputs and positional unions deduplicate complete SQL rows", async () => {
  let opens = 0;
  const a = fromSource(function* () {
    opens++;
    yield { id: 1n, value: 5 };
    yield { id: 1, value: 5n };
    yield { id: 1, value: 6 };
  });
  const b = fromRows([
    { n: 1, x: 5 },
    { n: 2n, x: 7n },
  ]);
  const report = sql("SELECT DISTINCT * FROM a UNION SELECT * FROM b", {
    a,
    b,
  });
  assert.deepEqual(await report.collect({ batchSize: 1 }), [
    { id: 1n, value: 5 },
    { id: 1, value: 6 },
    { id: 2n, value: 7n },
  ]);
  assert.equal(opens, 1);
  assert.deepEqual(
    await sql("SELECT DISTINCT * FROM a", { a }).select("id").collect(),
    [{ id: 1n }, { id: 1 }],
  );
  assert.deepEqual(
    await sql("SELECT DISTINCT id + 1 AS n FROM a", { a }).collect(),
    [{ n: 2n }],
  );
  // Integer and fractional division can produce distinct projected values.
  assert.deepEqual(
    await sql("SELECT DISTINCT *, id / 2 AS half FROM items", {
      items: fromColumns({ id: [7n, 7] }),
    }).collect(),
    [
      { id: 7n, half: 3n },
      { id: 7, half: 3.5 },
    ],
  );
  assert.deepEqual(
    await sql("SELECT id FROM a UNION ALL SELECT n FROM b", {
      a,
      b,
    }).toColumns(),
    { id: [1n, 1, 1, 1, 2n] },
  );
});

test("DataFrame operations keep typed keys even when SQL reads the same input", async () => {
  const a = fromColumns({ id: [1n, 1] }),
    b = fromColumns({ id: [1] });
  assert.deepEqual(
    await sql("SELECT id FROM a JOIN b USING (id)", { a, b }).toColumns(),
    { id: [1n, 1] },
  );
  assert.deepEqual(await a.join(b, "id").toColumns(), { id: [1] });
  assert.deepEqual(await a.groupBy("id").countRows().toColumns(), {
    id: [1n, 1],
    count: [1, 1],
  });
  assert.deepEqual(await a.agg(col("id").countDistinct()).collect(), [
    { id: 2 },
  ]);
  for (const frame of [a.distinct(), a.union(b)]) {
    assert.deepEqual(await frame.toColumns(), { id: [1n, 1] });
  }
});
