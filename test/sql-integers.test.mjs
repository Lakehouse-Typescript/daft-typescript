import assert from "node:assert/strict";
import test from "node:test";
import { fromRows, sql, sqlExpr } from "daft-typescript";

const a = 9007199254740992n;
const b = a + 1n;

test("SQL preserves adjacent identifiers through UNION, ordering and pagination", async () => {
  const report = sql(
    "(SELECT 9007199254740993 AS id UNION SELECT 9007199254740992 AS id " +
      "UNION SELECT 9007199254740991 AS id UNION SELECT 9007199254740993 AS id) ORDER BY 1 LIMIT 3",
  );
  for (const batchSize of [1, 4])
    assert.deepEqual(await report.toColumns({ batchSize }), {
      id: [Number.MAX_SAFE_INTEGER, a, b],
    });
  assert.throws(() => sql("SELECT 1 LIMIT 9007199254740993"), /limit/i);
  assert.throws(() => sql("SELECT 1 ORDER BY 9007199254740993"), /position/i);
});

test("SQL and sqlExpr use the original signed integer token in filters and expressions", async () => {
  const items = fromRows([{ id: a }, { id: b }, { id: 1n }, { id: null }]);
  assert.deepEqual(
    await sql("SELECT id FROM items WHERE id = 9007199254740993", {
      items,
    }).collect(),
    [{ id: b }],
  );
  assert.deepEqual(
    await items
      .filter(
        sqlExpr("id BETWEEN 1 AND 9007199254740993 AND id != 9007199254740992"),
      )
      .select(
        sqlExpr("id + 1 AS next_id"),
        sqlExpr("CASE id WHEN 1 THEN 0 ELSE 1 END AS flag"),
      )
      .collect(),
    [
      { next_id: b + 1n, flag: 1 },
      { next_id: 2n, flag: 0 },
    ],
  );
  assert.deepEqual(
    await sql(`SELECT '9007199254740993' AS text_id, 9007199254740991 AS small_id,
      -9223372036854775808 AS lo, 9223372036854775807 AS hi,
      - ( /* 12 */ 9007199254740993 ) AS neg, +009007199254740993 AS pos`).collect(),
    [
      {
        text_id: b.toString(),
        small_id: Number.MAX_SAFE_INTEGER,
        lo: -(1n << 63n),
        hi: (1n << 63n) - 1n,
        neg: -b,
        pos: b,
      },
    ],
  );
});

test("SQL aggregate identity distinguishes rounded neighbors in SELECT and HAVING", async () => {
  const items = fromRows([
    { n: 1, shop: 7 },
    { n: 2, shop: 7 },
  ]);
  const report = sql(
    `SELECT SUM(9007199254740992 + n) AS x, SUM(9007199254740993 + n) AS y
     FROM items GROUP BY shop HAVING SUM(9007199254740993 + n) > SUM(9007199254740992 + n)`,
    { items },
  );
  assert.deepEqual(await report.collect({ batchSize: 1 }), [
    { x: 2n * a + 3n, y: 2n * b + 3n },
  ]);
});

test("SQL recomputes wide integer results from the original safe operands", async () => {
  const items = fromRows([{ n: Number.MAX_SAFE_INTEGER }, { n: 2 }]);
  const results = items.select(
    sqlExpr("n + 2 AS total"),
    sqlExpr("-n - 2 AS difference"),
    sqlExpr("n * 3 AS product"),
    sqlExpr("n + 2 = 9007199254740993 AS matched"),
    sqlExpr("(n + 2) - 2 AS original"),
  );
  assert.deepEqual(await results.collect({ batchSize: 1 }), [
    {
      total: b,
      difference: -b,
      product: (a - 1n) * 3n,
      matched: true,
      original: a - 1n,
    },
    { total: 4, difference: -4, product: 6, matched: false, original: 2 },
  ]);
  assert.deepEqual(
    await sql(
      "SELECT 5 / 2 AS half, 1.5 + 1 AS fraction, -9007199254740993 / 2 AS wide",
    ).collect(),
    [{ half: 2.5, fraction: 2.5, wide: -b / 2n }],
  );
});

test("mixed SQL equality agrees with ordering at the safe integer boundary", async () => {
  const items = fromRows([
    { n: Number(a) },
    { n: b },
    { n: 0.5 },
    { n: NaN },
    { n: null },
  ]);
  const report = sql(
    `SELECT n = 9007199254740992 AS eq, 9007199254740992 != n AS ne,
       n BETWEEN 9007199254740992 AND 9007199254740992 AS same,
       CASE n WHEN 9007199254740992 THEN 1 ELSE 0 END AS flag FROM items`,
    { items },
  );
  assert.deepEqual(await report.toColumns(), {
    eq: [true, false, false, false, null],
    ne: [false, true, true, true, null],
    same: [true, false, false, false, null],
    flag: [1, 0, 0, 0, 0],
  });
});

test("SQL ABS and ROUND retain bigint precision and numeric rounding rules", async () => {
  const items = fromRows(
    [-b, b, 0n, -2.5, -0.25, 2.5, null].map((n) => ({ n })),
  );
  assert.deepEqual(
    await sql("SELECT ABS(n) AS magnitude, ROUND(n) AS rounded FROM items", {
      items,
    }).toColumns(),
    {
      magnitude: [b, b, 0n, 2.5, 0.25, 2.5, null],
      rounded: [-b, b, 0n, -3, 0, 3, null],
    },
  );
});
