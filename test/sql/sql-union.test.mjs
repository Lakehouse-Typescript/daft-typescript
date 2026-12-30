import assert from "node:assert/strict";
import { DatabaseSync } from "node:sqlite";
import test from "node:test";
import { fromRows, fromSource, sql } from "daft-typescript";

test("SQL unions agree with SQLite on positions, duplicates, ordering and pagination", async (t) => {
  const db = new DatabaseSync(":memory:");
  t.after(() => db.close());
  db.exec(
    "CREATE TABLE sales(id,amount); INSERT INTO sales VALUES (1,3),(2,1),(2,1),(3,NULL)",
  );
  const sales = fromRows(db.prepare("SELECT * FROM sales").all());
  for (const text of [
    "SELECT id FROM sales UNION ALL SELECT id FROM sales ORDER BY id DESC LIMIT 2",
    "SELECT id AS n FROM sales UNION SELECT amount AS price FROM sales ORDER BY n NULLS LAST",
    "SELECT * FROM sales UNION ALL SELECT amount,id FROM sales ORDER BY 1 NULLS FIRST,2 DESC NULLS LAST LIMIT 5 OFFSET 1",
    "SELECT id FROM sales UNION ALL SELECT id FROM sales LIMIT 0",
    "SELECT id FROM sales WHERE false UNION ALL SELECT amount FROM sales WHERE false",
    "SELECT sum(amount) AS total FROM sales UNION ALL SELECT count(*) AS n FROM sales ORDER BY 1",
    "SELECT 1 AS a UNION SELECT 1 AS b UNION ALL SELECT 1 AS c",
    "SELECT 1 AS a UNION ALL SELECT 1 AS b UNION SELECT 1 AS c",
    "SELECT id AS k FROM sales UNION SELECT amount FROM sales UNION ALL SELECT id FROM sales ORDER BY k DESC NULLS LAST LIMIT 5 OFFSET 1",
    "SELECT NULL AS a UNION ALL SELECT NULL AS b UNION SELECT NULL AS c",
  ]) {
    const expected = db
      .prepare(text)
      .all()
      .map((row) => ({ ...row }));
    const report = sql(text, { sales });
    if (text.endsWith("LIMIT 5 OFFSET 1")) {
      assert.match(report.explain(), /Top 6/);
    }
    for (const batchSize of [1, 3, 100]) {
      assert.deepEqual(await report.collect({ batchSize }), expected, text);
    }
  }
});

test("parentheses scope branch ordering, slices and mixed unions", async () => {
  const sales = fromRows([{ id: 3 }, { id: 1 }, { id: 2 }]);
  for (const [text, values] of [
    ["SELECT 1 AS a UNION ALL (SELECT 1 AS b UNION SELECT 1 AS c)", [1, 1]],
    ["(SELECT 1 AS a UNION ALL SELECT 1 AS b) UNION SELECT 1 AS c", [1]],
    ["SELECT 1 AS a UNION ALL (SELECT 1 AS b) UNION SELECT 1 AS c", [1]],
    [
      "SELECT 0 AS a UNION ALL /* page */ (SELECT id FROM sales ORDER BY id DESC LIMIT 1 OFFSET 1)",
      [0, 2],
    ],
    [
      "(SELECT id AS a FROM sales ORDER BY id LIMIT 1) UNION ALL SELECT id FROM sales ORDER BY a DESC LIMIT 2",
      [3, 2],
    ],
    [
      "SELECT 0 AS a UNION ALL (SELECT 2 AS b UNION ALL SELECT 3 AS c ORDER BY b DESC LIMIT 1)",
      [0, 3],
    ],
    [
      "(SELECT id AS a FROM sales ORDER BY id LIMIT 1) UNION ALL (SELECT id FROM sales ORDER BY id DESC LIMIT 1) ORDER BY a DESC LIMIT 1",
      [3],
    ],
    [
      "SELECT 5 AS a UNION ALL (SELECT id FROM sales ORDER BY id DESC LIMIT 2) /* LIMIT 1 */ ORDER BY 1 OFFSET 1;",
      [3, 5],
    ],
    [
      "(SELECT 2 AS a UNION SELECT 1 AS b UNION ALL SELECT 4 AS x) ORDER BY a DESC LIMIT 2",
      [4, 2],
    ],
    [
      "SELECT 5 AS a UNION ALL (SELECT 2 AS b UNION (SELECT 3 AS c UNION SELECT 4 AS d) ORDER BY 1 LIMIT 2) ORDER BY a DESC",
      [5, 3, 2],
    ],
    [
      "(SELECT 2 AS a UNION ALL (SELECT 1 AS b UNION SELECT 3 AS c) ORDER BY 1 LIMIT 2) UNION ALL SELECT 5 AS d ORDER BY a DESC",
      [5, 2, 1],
    ],
    ["SELECT 5 AS a UNION ALL SELECT 7 AS n UNION (SELECT 3 AS b) LIMIT 0", []],
  ]) {
    assert.deepEqual((await sql(text, { sales }).toColumns()).a, values, text);
  }
});

test("one-shot wildcards align by position before distinctness and projection", async () => {
  const opens = [];
  const a = fromSource(function* () {
    opens.push("a");
    yield { id: 1, amount: 3 };
    yield { id: 1, amount: 7 };
  });
  const b = fromSource(function* () {
    opens.push("b");
    yield { cost: 1, value: 3 };
    yield { cost: 2, value: 5 };
  });
  const report = sql("SELECT * FROM a UNION SELECT * FROM b ORDER BY 2 DESC", {
    a,
    b,
  }).select("id");
  assert.deepEqual(opens, []);
  assert.deepEqual(await report.collect({ batchSize: 1 }), [
    { id: 1 },
    { id: 2 },
    { id: 1 },
  ]);
  assert.deepEqual(opens, ["a", "b"]);
});

test("a preview can stop before the second branch opens", async () => {
  const a = fromRows([{ id: 1 }, { id: 2 }]);
  const b = fromSource(() => assert.fail("unexpected scan"));
  for (const op of ["UNION ALL", "UNION"]) {
    const report = sql(`SELECT * FROM a ${op} SELECT * FROM b LIMIT 1`, {
      a,
      b,
    });
    assert.deepEqual(await report.columnNames(), ["id"]);
    assert.deepEqual(await report.collect(), [{ id: 1 }]);
  }
});

test("SQL checks branch widths and ordering while DataFrame unions retain their schema contract", async () => {
  const a = fromRows([{ x: 1 }]),
    b = fromRows([{ y: 2 }]);
  for (const how of ["union", "unionAll"]) {
    await assert.rejects(a[how](b).collect(), /identical column names/);
  }
  assert.throws(
    () => sql("SELECT 1 AS x UNION SELECT 1 AS y, 2 AS z"),
    /same number/,
  );
  const stream = fromSource(() => [{ y: 1, z: 2 }]);
  await assert.rejects(
    sql("SELECT 1 AS x UNION SELECT * FROM stream", { stream }).collect(),
    /same number/,
  );
  assert.throws(
    () => sql("SELECT 1 AS x LIMIT 1 UNION SELECT 2 AS x"),
    /Parenthesize/,
  );
  for (const by of ["0", "2", "missing", "sum(x)"]) {
    assert.throws(
      () => sql(`SELECT 1 AS x UNION SELECT 2 AS y ORDER BY ${by}`),
      /ORDER BY/,
    );
  }
  for (const text of [
    "(SELECT 1 AS x UNION SELECT 2 AS y ORDER BY 1) ORDER BY 1",
    "SELECT 1 AS x UNION SELECT 2 AS y LIMIT 1 LIMIT 2",
    "SELECT 1 AS x UNION (SELECT 2 AS y) OFFSET 1 OFFSET 2",
    "SELECT 1 AS x UNION (SELECT 2 AS y) LIMIT 1; SELECT 2",
    "SELECT 1 AS x UNION (SELECT 2 AS y) ORDER BY 1 FOR UPDATE",
  ]) {
    assert.throws(
      () => sql(text),
      /Syntax error|single LIMIT|single SELECT/,
      text,
    );
  }
});
