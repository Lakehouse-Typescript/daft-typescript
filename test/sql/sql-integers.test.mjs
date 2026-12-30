import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { col, fromColumns, fromRows, sql, sqlExpr } from "daft-typescript";

const a = 9007199254740992n;
const b = a + 1n;

test("SQL SUM ranks and filters adjacent wide totals exactly", async (t) => {
  const db = new DatabaseSync(":memory:");
  t.after(() => db.close());
  db.exec(`CREATE TABLE payments(tenant TEXT, cents INTEGER);
    INSERT INTO payments VALUES ('east',9007199254740991),('west',1),
      ('east',2),('west',9007199254740991),('south',NULL)`);
  const payments = fromRows(db.prepare("SELECT * FROM payments").all());
  for (const text of [
    "SELECT tenant, SUM(cents) AS total FROM payments GROUP BY tenant ORDER BY total DESC NULLS LAST, tenant DESC LIMIT 1",
    "SELECT tenant FROM payments GROUP BY tenant HAVING SUM(cents) > 9007199254740992",
    "SELECT tenant, SUM(cents + 2) AS total FROM payments GROUP BY tenant ORDER BY tenant",
    "SELECT tenant, SUM(-cents) AS total FROM payments GROUP BY tenant ORDER BY SUM(-cents) NULLS LAST",
  ]) {
    const statement = db.prepare(text);
    statement.setReadBigInts(true);
    const expected = statement.all().map((row) => ({ ...row }));
    for (const batchSize of [1, 2, 32]) {
      assert.deepEqual(
        await sql(text, { payments }).collect({ batchSize }),
        expected,
        text,
      );
    }
  }
});

test("SQL SUM combines integer representations and preserves ordinary number results", async () => {
  const max = Number.MAX_SAFE_INTEGER;
  for (const [values, total] of [
    [[null, null], null],
    [[1, null, 2], 3],
    [[max, 2, -max], 2],
    [[max, 2, -max, 0.5], 2.5],
    [[max, 2, 0.5, -max], 2.5],
    [[1e16, 1, -1e16], 1],
    [[1e308, 1e308, -1e308], 1e308],
    [[max, 2, -b], 0n],
    [[b, 1, -b, null], 1n],
    [[2n ** 256n, 2, -(2n ** 256n)], 2n],
    [[-max, -2], -b],
    [[max, 1], a],
    [[-1n, 1n], 0n],
  ]) {
    for (const x of [values, values.toReversed()]) {
      const data = fromColumns({ x });
      assert.deepEqual(
        await data.agg(sqlExpr("sum(x) AS total")).collect({ batchSize: 1 }),
        [{ total }],
      );
    }
  }
  const data = fromColumns({ x: [max, 2, -max, null, 1n] });
  const running = sqlExpr("sum(x) AS total").over({ rows: [null, 0] });
  assert.deepEqual(await data.select(running).toColumns(), {
    total: [max, b, 2, 2, 3n],
  });
  assert.deepEqual(await data.agg(sqlExpr("sum(x) + 1 AS total")).collect(), [
    { total: 4n },
  ]);
  await assert.rejects(data.agg(col("x").sum()).collect(), /number/);
});

test("SQL floating operations accept exactly representable wide sums", async () => {
  const payments = fromColumns({ cents: [Number.MAX_SAFE_INTEGER, 1] });
  const query = sql(
    `SELECT SQRT(SUM(cents)) AS root, SUM(cents) * 0.5 AS half,
       0.5 * SUM(cents) AS reversed, SUM(cents) / 2.5 AS ratio,
       0.5 / SUM(cents) AS reciprocal, SUM(cents) % 2.5 AS remainder,
       SUM(cents) / 100 AS whole FROM payments`,
    { payments },
  );
  const n = Number(a);
  assert.deepEqual(await query.collect({ batchSize: 1 }), [
    {
      root: Math.sqrt(n),
      half: n * 0.5,
      reversed: n * 0.5,
      ratio: n / 2.5,
      reciprocal: 0.5 / n,
      remainder: n % 2.5,
      whole: a / 100n,
    },
  ]);
  const values = fromColumns({ x: [2n ** 100n, -a, 3n, null] });
  assert.deepEqual(
    await values
      .select(sqlExpr("0.25 - x AS diff"), sqlExpr("x + 0.25 AS total"))
      .toColumns(),
    {
      diff: [0.25 - 2 ** 100, 0.25 + n, -2.75, null],
      total: [2 ** 100 + 0.25, -n + 0.25, 3.25, null],
    },
  );
});

test("SQL checks a wide integer before converting it to floating point", async () => {
  for (const x of [[Number.MAX_SAFE_INTEGER, 2], [-b], [2n ** 1024n]]) {
    const data = fromColumns({ x });
    for (const expression of ["SQRT(SUM(x))", "SUM(x) * 0.5", "0.5 / SUM(x)"]) {
      await assert.rejects(
        sql(`SELECT ${expression} AS result FROM data`, { data }).collect(),
        /bigint exactly as a floating-point number/,
      );
    }
  }
});

test("SQL SUM requires safe integer numbers alongside bigints", async () => {
  for (const value of [0.25, Number(a), Infinity, NaN]) {
    for (const x of [
      [value, 1n],
      [1n, value],
    ]) {
      const data = fromColumns({ x });
      await assert.rejects(
        sql("SELECT SUM(x) FROM data", { data }).collect(),
        /safe integer/,
      );
    }
  }
});

test("SQL preserves adjacent identifiers through UNION, ordering and pagination", async () => {
  const report = sql(
    "(SELECT 9007199254740993 AS id UNION SELECT 9007199254740992 AS id " +
      "UNION SELECT 9007199254740991 AS id UNION SELECT 9007199254740993 AS id) ORDER BY 1 LIMIT 3",
  );
  for (const batchSize of [1, 4]) {
    assert.deepEqual(await report.toColumns({ batchSize }), {
      id: [Number.MAX_SAFE_INTEGER, a, b],
    });
  }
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
