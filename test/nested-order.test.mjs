import assert from "node:assert/strict";
import test from "node:test";
import { torch } from "pytorch-typescript";
import { col, denseRank, fromColumns, rank, sql } from "daft-typescript";

function indexed(x) {
  return fromColumns({ id: x.map((_, i) => i), x });
}

test("list order uses the first differing value, then prefix length and stable ties", async () => {
  const data = indexed([[2], [10], [], [2, 3], [2, null], [2, 1], null, [2]]);
  const sorted = data.sort("x");
  const window = { orderBy: "x" };
  for (const batchSize of [1, 3, 64]) {
    const opts = { batchSize };
    assert.deepEqual(
      (await sorted.toColumns(opts)).id,
      [2, 0, 7, 5, 3, 4, 1, 6],
    );
    assert.deepEqual((await sorted.limit(2).toColumns(opts)).id, [2, 0]);
    assert.deepEqual(
      (
        await sql("SELECT id FROM data ORDER BY x DESC NULLS LAST LIMIT 3", {
          data,
        }).toColumns(opts)
      ).id,
      [1, 4, 3],
    );
    assert.deepEqual(
      await data
        .select(rank().over(window), denseRank().over(window))
        .toColumns(opts),
      { rank: [2, 7, 1, 5, 6, 4, 8, 2], dense_rank: [2, 6, 1, 4, 5, 3, 7, 2] },
    );
    assert.deepEqual(
      await sql("SELECT min(x) AS lo, max(x) AS hi FROM data", {
        data,
      }).collect(opts),
      [{ lo: [], hi: [10] }],
    );
    assert.deepEqual(
      (await data.filter(col("x").between([2], [2, 3])).toColumns(opts)).id,
      [0, 3, 5, 7],
    );
  }
});

test("binary keys use unsigned bytes and respect view boundaries", async () => {
  const x = [
    Buffer.from([255]),
    Uint8Array.of(128),
    Uint8Array.of(0, 1),
    Uint8Array.of(254, 0, 253).subarray(1, 2),
    Buffer.alloc(0),
    Uint8Array.of(255),
  ];
  const data = indexed(x);
  for (const batchSize of [1, 4, 16]) {
    assert.deepEqual(
      (await data.sort("x").toColumns({ batchSize })).id,
      [4, 3, 2, 1, 0, 5],
    );
    assert.deepEqual(
      (await data.sort("x", true).limit(3).toColumns({ batchSize })).id,
      [0, 5, 1],
    );
    assert.deepEqual(
      await data
        .agg(col("x").min().alias("lo"), col("x").max().alias("hi"))
        .collect({ batchSize }),
      [{ lo: x[4], hi: x[0] }],
    );
  }
  assert.deepEqual((await data.distinct("x").toColumns()).id, [0, 1, 2, 3, 4]);
});

test("struct order uses canonical UTF-8 field names and recursive values", async () => {
  const data = indexed([
    { a: [10], z: 0 },
    { z: 1, a: [2] },
    { a: [2], z: 1 },
    { a: [2], z: -1 },
    { a: [2] },
    { "🚚": 1 },
    { "！": 99 },
  ]);
  assert.deepEqual(
    (await data.sort("x").toColumns()).id,
    [4, 3, 1, 2, 0, 6, 5],
  );
  assert.deepEqual(
    (await data.distinct("x").toColumns()).id,
    [0, 1, 3, 4, 5, 6],
  );
  assert.deepEqual(
    (await data.select(rank().over({ orderBy: "x" })).toColumns()).rank,
    [5, 3, 3, 2, 1, 7, 6],
  );
});

test("typed lists and tensors compare numeric contents with exact wide integer boundaries", async () => {
  const wide = 2n ** 53n;
  const data = indexed([
    BigInt64Array.of(wide + 1n),
    Float64Array.of(Number(wide)),
    [wide],
    Int32Array.of(10),
    [2],
    Int16Array.of(2, -1),
  ]);
  assert.deepEqual((await data.sort("x").toColumns()).id, [4, 5, 3, 1, 2, 0]);
  assert.deepEqual(
    (await data.filter(col("x").gt([wide])).toColumns()).id,
    [0],
  );
  assert.deepEqual(
    (await data.distinct("x").toColumns()).id,
    [0, 1, 2, 3, 4, 5],
  );
  const tensors = indexed(
    [[[10]], [[2]], [[2, 3]], [3], 0].map((v) => torch.tensor(v)),
  );
  assert.deepEqual((await tensors.sort("x").toColumns()).id, [4, 3, 1, 2, 0]);
});

test("nested nulls, NaNs, dates and Unicode follow scalar ordering in both directions", async () => {
  const expected = [[-Infinity], [1], [Infinity], [NaN], [null]];
  const rows = fromColumns({ x: [expected.toReversed(), expected] });
  const { asc, desc } = await rows
    .select(
      col("x").list.sort().alias("asc"),
      col("x").list.sort(true).alias("desc"),
    )
    .toColumns();
  assert.deepEqual(asc, [expected, expected]);
  assert.deepEqual(desc, [expected.toReversed(), expected.toReversed()]);
  const data = indexed([
    [new Date(10), "abc"],
    [new Date(2), "🚚"],
    [new Date(2), "！"],
    [new Date(2), "\t"],
  ]);
  assert.deepEqual((await data.sort("x").toColumns()).id, [3, 2, 1, 0]);
});

test("incompatible nested values follow the scalar comparison contract", async () => {
  for (const x of [
    [[1], ["1"]],
    [[1], { n: 1 }],
    [new Date(1), [1]],
  ]) {
    for (const values of [x, x.toReversed()]) {
      await assert.rejects(
        indexed(values).sort("x").collect(),
        /different types/,
      );
    }
  }
});
