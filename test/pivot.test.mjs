import assert from "node:assert/strict";
import test from "node:test";
import { col, fromColumns, fromRows, fromSource, sql } from "daft-typescript";

test("discovery keeps typed keys distinct and reserves existing names across batches", async () => {
  const pivot = fromColumns({
    shop: Array(10).fill("a"),
    k: [null, "null", "null_1", 1, "1", 1n, "shop", "shop_1", "", "empty"],
    v: [125, 225, 12, 50, 3, 7, 6, 1, 0, 8],
  }).pivot("shop", "k", "v");
  assert.deepEqual(await pivot.columnNames(), [
    "shop",
    "null",
    "null_2",
    "null_1",
    "1",
    "1_1",
    "1_2",
    "shop_2",
    "shop_1",
    "empty_1",
    "empty",
  ]);
  for (const batchSize of [1, 4, 100]) {
    assert.deepEqual(await pivot.collect({ batchSize }), [
      {
        shop: "a",
        null: 125,
        null_2: 225,
        null_1: 12,
        1: 50,
        "1_1": 3,
        "1_2": 7,
        shop_2: 6,
        shop_1: 1,
        empty_1: 0,
        empty: 8,
      },
    ]);
  }
});

test("string selectors match unique display names and reject ambiguity across groups", async () => {
  const rows = fromRows([
    { shop: "a", k: null, v: 125 },
    { shop: "b", k: "null", v: 225 },
    { shop: "a", k: 42, v: 60 },
    { shop: "a", k: 42, v: 2 },
  ]);
  await assert.rejects(
    rows.pivot("shop", "k", "v", "sum", ["null"]).collect({ batchSize: 1 }),
    /Ambiguous pivot label "null".*value, name/,
  );
  const filtered = rows.pivot("shop", "k", "v", "sum", ["42", "other"]);
  assert.deepEqual(await filtered.collect(), [
    { shop: "a", 42: 62, other: null },
    { shop: "b", 42: null, other: null },
  ]);
  const report = rows.pivot("shop", "k", "v", "sum", [
    { value: null, name: "missing" },
    { value: "null", name: "literal" },
    "42",
  ]);
  assert.deepEqual(await report.columnNames(), [
    "shop",
    "missing",
    "literal",
    "42",
  ]);
  assert.deepEqual(
    await sql("SELECT shop, missing, literal FROM report ORDER BY shop", {
      report,
    }).collect(),
    [
      { shop: "a", missing: 125, literal: null },
      { shop: "b", missing: null, literal: 225 },
    ],
  );
});

test("named pivots are lazy and evaluate a single stream once, preserving group and list order", async () => {
  let opens = 0;
  const source = fromSource(function* () {
    opens++;
    yield { shop: "a", k: "1", v: 8 };
    yield { shop: "b", k: "other", v: 7 };
    yield { shop: "a", k: 1, v: 9 };
    yield { shop: "a", k: "1", v: null };
    yield { shop: "a", k: "1", v: 10 };
  });
  const pivot = source.pivot(
    col("shop").str.upper().alias("group"),
    "k",
    "v",
    "list",
    [
      { value: 1, name: "number" },
      { value: "1", name: "text" },
    ],
  );
  assert.deepEqual(await pivot.columnNames(), ["group", "number", "text"]);
  assert.equal(opens, 0);
  assert.deepEqual(await pivot.collect({ batchSize: 1 }), [
    { group: "A", number: [9], text: [8, null, 10] },
    { group: "B", number: null, text: null },
  ]);
  assert.equal(opens, 1);
});

test("typed selectors use structural equality, including nulls, NaN, dates and byte arrays", async () => {
  const values = [
    null,
    NaN,
    new Date(0),
    Uint8Array.of(1, 2),
    { x: 1, y: 2 },
    [1, 2],
    "1,2",
    true,
    "true",
  ];
  const rows = fromRows([
    ...values.map((k) => ({ shop: "a", k, v: null })),
    ...values.map((k) => ({ shop: "a", k, v: 42 })),
  ]);
  const selectors = structuredClone(values).map((value, i) => ({
    value,
    name: "c" + i,
  }));
  selectors[4].value = { y: 2, x: 1 };
  for (const [op, n] of [
    ["count", 1],
    ["countAll", 2],
    ["sum", 42],
  ]) {
    const [row] = await rows
      .pivot("shop", "k", "v", op, selectors)
      .collect({ batchSize: 2 });
    assert.deepEqual(row, {
      shop: "a",
      ...Object.fromEntries(selectors.map(({ name }) => [name, n])),
    });
  }
});

test("empty input, unusual field names and invalid selectors", async () => {
  const empty = fromColumns({ shop: [], k: [], v: [] });
  assert.deepEqual(
    await empty.pivot("shop", "k", "v", "sum", ["a"]).toColumns(),
    { shop: [], a: [] },
  );
  assert.deepEqual(await empty.pivot("shop", "k", "v").columnNames(), ["shop"]);
  const data = fromRows([
    { shop: "a", k: "__proto__", v: 3 },
    { shop: "a", k: "constructor", v: 4 },
  ]);
  assert.deepEqual(await data.pivot("shop", "k", "v").collect(), [
    { shop: "a", ["__proto__"]: 3, constructor: 4 },
  ]);
  assert.throws(
    () => data.pivot("shop", "k", "v", "sum", [{ value: null, name: "shop" }]),
    /Duplicate column/,
  );
  assert.throws(
    () => data.pivot("shop", "k", "v", "sum", [{ name: "missing" }]),
    /value, name/,
  );
  assert.throws(
    () => data.pivot("shop", "k", "v", "sum", ["a", "a"]),
    /Duplicate column/,
  );
});
