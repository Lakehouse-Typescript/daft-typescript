import assert from "node:assert/strict";
import test from "node:test";
import { col, fromRows, fromSource, lag, rowNumber } from "daft-typescript";

test("window keys see the whole partition and retain the first input row", async () => {
  const rows = [
    { meter: "a", t: 3, state: "on" },
    { meter: "b", t: 2, state: "off" },
    { meter: "a", t: 1, state: "off" },
    { meter: "a", t: 2, state: "on" },
    { meter: "b", t: 1, state: "on" },
    { meter: "a", t: 4, state: "off" },
  ];
  const frame = fromRows(rows);
  const w = { partitionBy: "meter", orderBy: "t" };
  const byPosition = frame.distinct("meter", rowNumber().over(w));
  const byPrevious = frame.dropDuplicates("meter", lag("state").over(w));
  for (const batchSize of [1, 2, 3, 5, 64]) {
    assert.deepEqual(await byPosition.collect({ batchSize }), rows);
    assert.deepEqual(await byPrevious.collect({ batchSize }), rows.slice(0, 5));
    assert.deepEqual(
      await byPrevious.select("t").limit(3).toColumns({ batchSize }),
      { t: [3, 2, 1] },
    );
  }
});

test("a reduction used as a distinct key has one value across batches", async () => {
  const rows = [{ n: 3 }, { n: 2 }, { n: 1 }];
  const frame = fromRows(rows).distinct(col("n").max());
  assert.deepEqual(await frame.collect({ batchSize: 1 }), [rows[0]]);
  assert.deepEqual(await frame.collect({ batchSize: 2 }), [rows[0]]);
});

test("row keys stream while window results respect downstream batch sizes", async () => {
  let reads = 0;
  const input = fromSource(
    function* () {
      for (let i = 0; i < 7; i++) {
        reads++;
        yield { i };
      }
    },
    ["i"],
  );
  assert.deepEqual(await input.distinct("i").limit(1).collect(), [{ i: 0 }]);
  assert.equal(reads, 1);
  const sizes = [];
  await input
    .distinct(rowNumber().over({ orderBy: "i" }))
    .mapBatches((rows) => {
      sizes.push(rows.length);
      return rows;
    })
    .collect({ batchSize: 3 });
  assert.deepEqual(sizes, [3, 3, 1]);
  assert.equal(reads, 8);
});
