import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fromColumns, fromRows, sql, sqlExpr } from "daft-typescript";

test("SQL || keeps account labels distinct in groups, rankings and unions", async (t) => {
  const db = new DatabaseSync(":memory:");
  t.after(() => db.close());
  db.exec(`CREATE TABLE orders (shop TEXT, tenant INTEGER, account INTEGER);
    INSERT INTO orders VALUES ('a',1,2),('a',2,1),('a',1,3),('a',NULL,2),
      ('b',1,9007199254740992),('b',1,9007199254740993),('b',1,9007199254740993),
      ('c',NULL,NULL)`);
  const read = db.prepare("SELECT * FROM orders");
  read.setReadBigInts(true);
  const orders = fromRows(read.all());
  for (const query of [
    "SELECT COUNT(DISTINCT tenant || account) AS n FROM orders WHERE shop = 'a'",
    "SELECT DISTINCT tenant || ':' || account AS label FROM orders ORDER BY label NULLS LAST",
    `SELECT shop, COUNT(DISTINCT tenant || ':' || account) AS n FROM orders
      GROUP BY shop HAVING COUNT(DISTINCT tenant || account) > 1 ORDER BY n DESC, shop`,
    `SELECT shop || '-' || MAX(account) AS label FROM orders GROUP BY shop
      UNION SELECT 'b-' || 9007199254740993 AS label ORDER BY 1 NULLS LAST`,
    "SELECT 9007199254740993 || 9007199254740992 AS label, NULL || 1 AS missing",
  ]) {
    const expected = db
      .prepare(query)
      .all()
      .map((r) => ({ ...r }));
    for (const batchSize of [1, 3, 64]) {
      assert.deepEqual(
        await sql(query, { orders }).collect({ batchSize }),
        expected,
        query,
      );
    }
  }
});

test("SQL arithmetic binds before || and quoted text stays intact", async () => {
  const data = fromColumns({ x: [2, null], "x||y": ["a", "b"] });
  const results = await data
    .select(
      sqlExpr("'id-' || x + 1 || ':' || x * 3 AS label"),
      sqlExpr("x + 1 || x - 1 AS pair"),
      sqlExpr("('a' || 'b') + 'c' AS letters"),
      sqlExpr(`"x||y" /* || */ || '||' || (9007199254740993 + 2) AS exact`),
      sqlExpr("true || false AS flags"),
      sqlExpr("1 || 2 + 3 = '15' AS matched"),
    )
    .toColumns();
  assert.deepEqual(results, {
    label: ["id-3:6", null],
    pair: ["31", null],
    letters: ["abc", "abc"],
    exact: ["a||9007199254740995", "b||9007199254740995"],
    flags: ["truefalse", "truefalse"],
    matched: [true, true],
  });
  assert.deepEqual(
    await sql(
      "SELECT 'n-' || 1 + 2 AS v UNION SELECT 'n-' || 2 + 3 ORDER BY 1",
    ).collect(),
    [{ v: "n-3" }, { v: "n-5" }],
  );
  assert.throws(
    () => sql("SELECT 1 | 2, 'n-' || 1 + 2"),
    /Unsupported SQL operator/,
  );
});

test("SQL || joins like containers and checks incompatible operands", async () => {
  const data = fromColumns({
    l: [[1, null], new Uint8Array([0, 255]), null],
    r: [[3n], new Uint8Array([32]), [4]],
  });
  assert.deepEqual(
    await sql("SELECT l || r AS v FROM data", { data }).toColumns(),
    {
      v: [[1, null, 3n], new Uint8Array([0, 255, 32]), null],
    },
  );
  for (const x of [{ id: 7 }, [7], Buffer.of(7)]) {
    await assert.rejects(
      fromColumns({ x: [x] })
        .select(sqlExpr("x || '7' AS v"))
        .collect(),
      /scalars, two lists or two binary values/,
    );
  }
});

test("SQL CASE and COALESCE skip unused scalar and row branches", async () => {
  const data = fromColumns({
    shop: ["a", "b", "a", "a"],
    id: [4n, null, 4n, null],
    n: [0, 1, 0, 2],
  });
  const fallback = "9007199254740993 / n";
  const expr = `COALESCE(id, CASE WHEN n = 2 THEN 7 END, ${fallback})`;
  for (const batchSize of [1, 2, 16]) {
    assert.deepEqual(
      await sql(`SELECT id, ${expr} AS k FROM data`, { data }).toColumns({
        batchSize,
      }),
      { id: [4n, null, 4n, null], k: [4n, 9007199254740993n, 4n, 7] },
    );
    assert.deepEqual(
      await sql(
        `SELECT shop, COUNT(DISTINCT ${expr}) AS n FROM data GROUP BY shop ORDER BY shop`,
        { data },
      ).collect({ batchSize }),
      [
        { shop: "a", n: 2 },
        { shop: "b", n: 1 },
      ],
    );
  }
  for (const expr of [
    "CASE WHEN TRUE THEN 1 ELSE 9007199254740993 / 0 END",
    "CASE WHEN NULL THEN 9007199254740993 / 0 ELSE 1 END",
    "COALESCE(NULL, 1, 9007199254740993 / 0)",
  ]) {
    assert.deepEqual(await sql(`SELECT ${expr} AS result`).collect(), [
      { result: 1 },
    ]);
  }
  assert.deepEqual(
    await data
      .agg(
        sqlExpr(
          "CASE WHEN COUNT(*) > 0 THEN COALESCE(MIN(id), 9007199254740993 / 0) ELSE 9007199254740993 / 0 END AS v",
        ),
      )
      .collect(),
    [{ v: 4n }],
  );
  await assert.rejects(
    sql("SELECT COALESCE(NULL, 9007199254740993 / 0) AS v").collect(),
    /Division by zero/,
  );
});

test("SQL boolean shortcuts protect fallible expressions and retain unknown results", async () => {
  const data = fromRows([
    { ok: true, n: 0n },
    { ok: false, n: 2n },
    { ok: null, n: 2n },
  ]);
  const query = sql(
    "SELECT ok OR 8 / n > 5 AS a, NOT ok AND 8 / n > 2 AS b FROM data",
    { data },
  );
  for (const batchSize of [1, 2, 10]) {
    assert.deepEqual(await query.collect({ batchSize }), [
      { a: true, b: false },
      { a: false, b: true },
      { a: null, b: null },
    ]);
  }
});
