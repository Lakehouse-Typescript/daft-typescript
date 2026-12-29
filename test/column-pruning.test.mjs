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
