import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fromColumns, fromRows, sql, sqlExpr } from "daft-typescript";

test("SQL membership agrees with SQLite for exact IDs, NULL and row expressions", async (t) => {
  const db = new DatabaseSync(":memory:");
  t.after(() => db.close());
  db.exec(`CREATE TABLE orders (seq INTEGER, id INTEGER, fallback INTEGER);
    INSERT INTO orders VALUES (1, 1, NULL), (2, NULL, 2), (3, 2, 2),
      (4, 3, 1), (5, 9007199254740992, 7), (6, 9007199254740993, 8),
      (7, -9007199254740993, 9)`);
  const read = db.prepare("SELECT * FROM orders");
  read.setReadBigInts(true);
  const orders = fromRows(read.all());
  const query = `SELECT
    id IN (1, 9007199254740993, -9007199254740993, NULL) AS included,
    id NOT IN (1, 9007199254740993, -9007199254740993, NULL) AS excluded,
    id IN (fallback, fallback + 2, 9007199254740993) AS matches,
    id NOT IN (fallback) AS different
    FROM orders ORDER BY seq`;
  const expected = db
    .prepare(query)
    .all()
    .map((row) =>
      Object.fromEntries(
        Object.entries(row).map(([name, flag]) => [
          name,
          flag == null ? null : Boolean(flag),
        ]),
      ),
    );
  const report = sql(query, { orders });
  for (const batchSize of [1, 3, 64]) {
    assert.deepEqual(await report.collect({ batchSize }), expected);
  }
});

test("IN and NOT IN share SQL equality in filters, grouping and aliases", async () => {
  const orders = fromColumns({
    shop: ["a", "a", "b", "b", "c", "d", "d"],
    id: [1, 1n, 2, null, "1", 9007199254740992, 9007199254740993n],
  });
  const result = sql(
    `SELECT shop, COUNT(*) AS n
     FROM orders WHERE id IN (1, 2, 9007199254740993, 1)
     GROUP BY shop HAVING n IN (1, 2) AND shop NOT IN ('b')
     ORDER BY n DESC, shop`,
    { orders },
  );
  assert.deepEqual(await result.collect({ batchSize: 1 }), [
    { shop: "a", n: 2 },
    { shop: "d", n: 1 },
  ]);
  assert.deepEqual(
    await sql("SELECT id FROM orders WHERE id NOT IN (1, NULL)", {
      orders,
    }).collect(),
    [],
  );
  assert.deepEqual(
    await orders
      .select(
        sqlExpr("id IN (1) AS one"),
        sqlExpr("id NOT IN ('1', NULL) AS other"),
      )
      .toColumns(),
    {
      one: [true, true, false, null, false, false, false],
      other: [null, null, null, null, false, null, null],
    },
  );
});

test("SQL membership supports literal and aggregate inputs and checks list shape", async () => {
  assert.deepEqual(
    await sql(
      "SELECT 1 IN (2, 1) AS yes, NULL NOT IN (FALSE) AS missing",
    ).collect(),
    [{ yes: true, missing: null }],
  );
  const data = fromColumns({ n: [1, 2, 3] });
  assert.deepEqual(
    await data.agg(sqlExpr("SUM(n) IN (4, 6) AS ok")).collect(),
    [{ ok: true }],
  );
  assert.throws(
    () => sqlExpr("id IN (SELECT id FROM data)"),
    /Unsupported SQL/,
  );
  assert.throws(
    () => sqlExpr("(id, n) IN ((1, 2), (3, 4))"),
    /Unsupported SQL/,
  );
});
