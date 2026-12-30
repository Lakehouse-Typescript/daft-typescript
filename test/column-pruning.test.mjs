import assert from "node:assert/strict";
import test from "node:test";
import { col, fromColumns, fromSource, range } from "daft-typescript";

test("renaming, dropping, and explicit keys skip unrelated work", async () => {
  const input = fromColumns({
    id: [1, 2, 3, 4],
    k: [null, 2, 2, NaN],
  }).withColumn(
    "unused",
    col("id").map(() => {
      throw Error("unused");
    }),
  );
  assert.deepEqual(await input.exclude("unused").select("id").toColumns(), {
    id: [1, 2, 3, 4],
  });
  assert.deepEqual(
    await input.rename({ id: "k", k: "id" }).select("k").toColumns(),
    { k: [1, 2, 3, 4] },
  );
  assert.deepEqual(
    await input.dropNull("k").dropNaN("k").select("id").toColumns(),
    { id: [2, 3] },
  );
  assert.deepEqual(
    await input.distinct("k").select("id").toColumns({ batchSize: 1 }),
    { id: [1, 2, 4] },
  );
  assert.deepEqual(
    await input
      .distinct(col("k").max())
      .select("id")
      .toColumns({ batchSize: 1 }),
    { id: [1] },
  );
  await assert.rejects(input.distinct().select("id").collect(), /unused/);
  await assert.rejects(input.dropNull().select("id").collect(), /unused/);
});

test("schema edits preserve names, row counts, and one-shot discovery", async () => {
  let opens = 0;
  const input = fromSource(function* () {
    opens++;
    yield { x: 1, y: 2 };
    yield { x: 2, y: 3 };
  });
  const q = input
    .rename({ x: "__proto__", y: "constructor" })
    .drop("constructor");
  assert.deepEqual(await q.collect({ batchSize: 1 }), [
    { ["__proto__"]: 1 },
    { ["__proto__"]: 2 },
  ]);
  assert.equal(opens, 1);
  assert.deepEqual(await range(2).drop("id").collect(), [{}, {}]);
  const values = fromColumns({ x: [1], y: [2] });
  await assert.rejects(
    async () => values.rename({ x: "y" }).collect(),
    /Duplicate/,
  );
  await assert.rejects(
    async () => values.drop("z").collect(),
    /Unknown column/,
  );
  await assert.rejects(
    async () => values.rename({ z: "w" }).collect(),
    /Unknown column/,
  );
});

test("zero-column projections keep cardinality and literal star columns keep their identity", async () => {
  const input = range(3).withColumn(
    "bad",
    col("id").map(() => {
      throw Error("unused");
    }),
  );
  assert.deepEqual(await input.drop("id", "bad").collect(), [{}, {}, {}]);
  assert.deepEqual(await input.count().collect(), [{ count: 3 }]);
  const stars = fromColumns({ "*": [1], x: [2] });
  assert.deepEqual(await stars.drop("x").collect(), [{ "*": 1 }]);
  assert.deepEqual(await stars.rename({ x: "y" }).collect(), [
    { "*": 1, y: 2 },
  ]);
});

test("row-preserving unions prune both branches and align missing columns by name", async () => {
  const bad = col("id").map(() => assert.fail("unused union field"));
  const left = range(2).withColumn("bad", bad);
  const right = range(2, 4).withColumn("bad", bad);
  for (const union of ["concat", "unionAll", "unionAllByName"]) {
    assert.deepEqual(await left[union](right).select("id").toColumns(), {
      id: [0, 1, 2, 3],
    });
    assert.equal(await left[union](right).countRows(), 4);
  }
  const mixed = left.unionAllByName(right.withColumn("x", col("id").mul(2)));
  assert.deepEqual(await mixed.select("x").toColumns(), {
    x: [null, null, 4, 6],
  });
  await assert.rejects(
    left.union(right).select("id").collect(),
    /unused union field/,
  );
  await assert.rejects(mixed.select("wrong").collect(), /Unknown column/);
});

test("exploding and unpivoting retain the inputs that set row counts", async () => {
  const input = fromColumns({
    id: [1, 2, 3],
    a: [[2, 4], [], null],
    b: [[0, 1], null, []],
  }).withColumn(
    "bad",
    col("id").map(() => assert.fail("unused reshape field")),
  );
  const flat = input.explode(["a", "b"], { indexColumn: "i" });
  assert.deepEqual(await flat.columnNames(), ["id", "a", "b", "bad", "i"]);
  assert.deepEqual(await flat.select("id", "i").toColumns({ batchSize: 1 }), {
    id: [1, 1, 2, 3],
    i: [0, 1, null, null],
  });
  assert.equal(await flat.countRows(), 4);
  assert.equal(
    await input.explode("a", { ignoreEmptyAndNull: true }).countRows(),
    2,
  );
  const columns = input.unpivot("id", ["a", "b"]);
  assert.deepEqual(await columns.columnNames(), ["id", "variable", "value"]);
  assert.deepEqual(await columns.select("id", "value").toColumns(), {
    id: [1, 1, 2, 2, 3, 3],
    value: [[2, 4], [0, 1], [], null, null, []],
  });
  assert.deepEqual(await input.unpivot("id").select("variable").head(3), [
    { variable: "a" },
    { variable: "b" },
    { variable: "bad" },
  ]);
  assert.equal(await input.unpivot("id").countRows(), 9);
  await assert.rejects(
    input.unpivot("id").select("value").collect(),
    /unused reshape field/,
  );
  await assert.rejects(
    fromColumns({ a: [[1, 2]], b: [[1]] })
      .explode(["a", "b"])
      .countRows(),
    /matching lengths/,
  );
});

test("as-of projection resolves collisions before pruning and keeps both sets of keys", async () => {
  const fail = col("t").map(() => assert.fail("unused quote"));
  const trades = fromColumns({
    t: [2n, 1n, null],
    ticker: ["A", "B", "A"],
    price: [5, 6, 7],
  }).withColumn("slow", fail);
  const quotes = fromColumns({
    t: [1n, 1n],
    symbol: ["A", "B"],
    price: [3, 4],
  }).withColumn("slow", fail);
  const joined = trades.joinAsof(quotes, {
    on: "t",
    leftBy: "ticker",
    rightBy: "symbol",
    suffix: "_q",
  });
  assert.deepEqual(await joined.columnNames(), [
    "t",
    "ticker",
    "price",
    "slow",
    "symbol",
    "price_q",
    "slow_q",
  ]);
  assert.deepEqual(
    await joined.select("price_q", "t").toColumns({ batchSize: 1 }),
    { price_q: [3, 4, null], t: [2n, 1n, null] },
  );
  await assert.rejects(joined.select("missing").collect(), /Unknown column/);
  await assert.rejects(joined.select("slow_q").collect(), /unused quote/);
});
