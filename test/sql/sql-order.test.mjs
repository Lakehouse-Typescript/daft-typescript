import assert from "node:assert/strict";
import test from "node:test";
import { fromColumns, fromRows, fromSource, sql } from "daft-typescript";

const sales = fromColumns({
  shop: ["a", "b", "c", "b", "d", "c"],
  amount: [1, 20, 4, 20, null, null],
});

test("UTF-8 ordering agrees for filters, extrema, full sorts and top rows", async () => {
  const prefix = "region/𝔤".repeat(8);
  const suffixes = ["🚚", "！", "\u{10000}", "\ue000", "", "🚚west", "😃"];
  const labels = suffixes.map((suffix) => prefix + suffix);
  const expected = [...labels].sort((a, b) =>
    Buffer.compare(Buffer.from(a), Buffer.from(b)),
  );
  const data = fromColumns({ label: [...labels, null] });
  for (const batchSize of [1, 3, 12]) {
    assert.deepEqual(
      (await data.sort("label").toColumns({ batchSize })).label,
      [...expected, null],
    );
    assert.deepEqual(
      await sql("SELECT MIN(label) AS lo, MAX(label) AS hi FROM data", {
        data,
      }).collect({ batchSize }),
      [{ lo: prefix, hi: prefix + "🚚west" }],
    );
    assert.deepEqual(
      (
        await sql(
          "SELECT label FROM data WHERE label > '" +
            prefix +
            "！' ORDER BY label DESC LIMIT 3",
          { data },
        ).toColumns({ batchSize })
      ).label,
      expected.slice(-3).reverse(),
    );
  }
});

test("group ranking uses the same values for aggregate calls, aliases and positions", async () => {
  for (const by of ["count(*)", "n", "2", "+2"]) {
    const report = sql(
      `SELECT shop, count(*) AS n FROM sales GROUP BY shop ORDER BY ${by} DESC, 1 LIMIT 1`,
      { sales },
    );
    assert.match(report.explain(), /Top 1/);
    for (const batchSize of [1, 3, 100]) {
      assert.deepEqual(await report.collect({ batchSize }), [
        { shop: "b", n: 2 },
      ]);
    }
  }
  const report = sql(
    "SELECT shop, sum(amount) AS revenue FROM sales GROUP BY shop ORDER BY sum(amount) DESC NULLS LAST, shop LIMIT 2 OFFSET 1",
    { sales },
  );
  assert.deepEqual(await report.collect(), [
    { shop: "c", revenue: 4 },
    { shop: "a", revenue: 1 },
  ]);
});

test("HAVING and sorting can share hidden aggregates without leaking them into results", async () => {
  const report = sql(
    `SELECT shop, sum(amount) + count(*) AS score FROM sales
     GROUP BY shop HAVING count(*) > 1 AND score > 0
     ORDER BY max(amount) - min(amount) DESC, avg(amount) DESC`,
    { sales },
  );
  assert.deepEqual(await report.columnNames(), ["shop", "score"]);
  assert.deepEqual(await report.collect({ batchSize: 1 }), [
    { shop: "b", score: 42 },
    { shop: "c", score: 6 },
  ]);
  assert.deepEqual(
    await sql(
      "SELECT shop FROM sales GROUP BY shop HAVING sum(amount) >= 1 ORDER BY count(DISTINCT amount), sum(amount) DESC",
      { sales },
    ).collect(),
    [{ shop: "b" }, { shop: "c" }, { shop: "a" }],
  );
  assert.deepEqual(
    await sql(
      "SELECT shop FROM sales GROUP BY shop ORDER BY sum(amount) DESC NULLS FIRST LIMIT 1",
      { sales },
    ).collect(),
    [{ shop: "d" }],
  );
});

test("input names, aliases and generated aggregate names stay separate", async () => {
  const data = fromRows([
    { __agg0: "a", x: 1 },
    { __agg0: "b", x: 12 },
  ]);
  assert.deepEqual(
    await sql(
      `SELECT __agg0, sum(x) AS __agg1, max(x) + 5 AS x FROM data GROUP BY __agg0
     HAVING __agg0 = 'b' OR sum(x) > 1 ORDER BY sum(x) DESC`,
      { data },
    ).collect(),
    [{ __agg0: "b", __agg1: 12, x: 17 }],
  );
  assert.throws(
    () => sql("SELECT __agg0, count(*) AS n FROM data", { data }),
    /must appear in GROUP BY/,
  );
  assert.throws(
    () =>
      sql("SELECT count(*) AS n FROM data GROUP BY __agg0 ORDER BY x", {
        data,
      }),
    /must appear in GROUP BY/,
  );
  assert.throws(
    () => sql("SELECT sum(count(*)) FROM data", { data }),
    /Nested aggregate/,
  );
});

test("ORDER BY uses default output names and HAVING gives grouping columns priority", async () => {
  assert.deepEqual(
    await sql(
      "SELECT count(*) FROM sales GROUP BY shop ORDER BY count DESC LIMIT 1",
      { sales },
    ).collect(),
    [{ count: 2 }],
  );
  assert.deepEqual(
    await sql(
      "SELECT sum(amount) FROM sales GROUP BY shop ORDER BY amount DESC NULLS LAST LIMIT 2",
      { sales },
    ).collect(),
    [{ amount: 40 }, { amount: 4 }],
  );
  assert.deepEqual(
    await sql(
      `SELECT shop AS amount, sum(amount) AS shop FROM sales
       GROUP BY shop HAVING shop != 'd' ORDER BY shop DESC`,
      { sales },
    ).collect(),
    [
      { amount: "b", shop: 40 },
      { amount: "c", shop: 4 },
      { amount: "a", shop: 1 },
    ],
  );
  const rows = fromRows([{ x: 3 }, { x: 2 }, { x: 2 }]);
  assert.deepEqual(
    await sql(
      "SELECT sum(x) FROM rows GROUP BY x HAVING x > 1 ORDER BY x DESC",
      { rows },
    ).collect(),
    [{ x: 4 }, { x: 3 }],
  );
});

test("global aggregate sort keys cannot surface through a wildcard", async () => {
  assert.throws(
    () => sql("SELECT * FROM sales ORDER BY count(*)", { sales }),
    /must appear in GROUP BY/,
  );
  const stream = fromSource(() => [{ x: 2 }, { x: 1 }]);
  await assert.rejects(
    sql("SELECT * FROM stream ORDER BY 1, sum(x)", { stream }).collect(),
    /must appear in GROUP BY/,
  );
});

test("ungrouped ranking, DISTINCT, nulls and empty global reductions retain SQL semantics", async () => {
  assert.deepEqual(
    await sql(
      "SELECT shop FROM sales ORDER BY amount DESC NULLS LAST, 1 LIMIT 3",
      { sales },
    ).collect(),
    [{ shop: "b" }, { shop: "b" }, { shop: "c" }],
  );
  assert.deepEqual(
    await sql(
      "SELECT DISTINCT upper(shop) AS label FROM sales ORDER BY 1 DESC LIMIT 3",
      { sales },
    ).collect(),
    [{ label: "D" }, { label: "C" }, { label: "B" }],
  );
  assert.deepEqual(
    await sql(
      "SELECT coalesce(sum(amount), 0) AS total, count(*) AS n FROM sales WHERE false ORDER BY 2",
      { sales },
    ).collect(),
    [{ total: 0, n: 0 }],
  );
  assert.deepEqual(
    await sql(
      "SELECT shop FROM sales GROUP BY shop HAVING count(*) > 2 ORDER BY count(*) DESC LIMIT 1",
      { sales },
    ).collect(),
    [],
  );
});

test("positions use the expanded select list and validate bounds", async () => {
  assert.deepEqual(
    await sql(
      "SELECT lower(shop) AS label, *, amount + 1 AS next FROM sales ORDER BY 4 ASC NULLS LAST LIMIT 1",
      { sales },
    ).collect(),
    [{ label: "a", shop: "a", amount: 1, next: 2 }],
  );
  for (const pos of ["-1", "0", "1.5", "3", "9007199254740992"]) {
    assert.throws(
      () => sql(`SELECT * FROM sales ORDER BY ${pos}`, { sales }),
      /ORDER BY position/,
    );
  }
  assert.throws(
    () => sql("SELECT shop FROM sales ORDER BY 2", { sales }),
    /ORDER BY position/,
  );
  assert.deepEqual(
    await sql(
      "SELECT * FROM sales GROUP BY shop, amount HAVING count(*) > 1 ORDER BY 2",
      { sales },
    ).collect(),
    [{ shop: "b", amount: 20 }],
  );
});

test("star positions discover a stream's schema once and survive downstream projection", async () => {
  let opens = 0;
  const stream = fromSource(async function* () {
    opens++;
    yield { shop: "a", amount: 5 };
    yield { shop: "b", amount: 12 };
  });
  const report = sql("SELECT * FROM stream ORDER BY 2 DESC LIMIT 1", {
    stream,
  }).select("shop");
  assert.equal(opens, 0);
  assert.deepEqual(await report.collect({ batchSize: 1 }), [{ shop: "b" }]);
  assert.equal(opens, 1);
  await assert.rejects(
    sql("SELECT * FROM stream ORDER BY 3", { stream }).collect(),
    /ORDER BY position/,
  );
});
