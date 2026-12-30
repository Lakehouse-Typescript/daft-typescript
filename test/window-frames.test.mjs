import test from "node:test";
import assert from "node:assert/strict";
import { col, countRows, fromColumns, lag, range } from "daft-typescript";

test("overlapping windows share row inputs across partitions, shifts and custom reductions", async () => {
  const data = fromColumns({
    k: ["a", "b", "a", "a", "b"],
    t: [3, 1, 2, 1, 2],
    n: [30, 4, 20, 10, 5],
  });
  const w = { partitionBy: "k", orderBy: "t", rows: [-1, 1] };
  for (const batchSize of [1, 3, 20]) {
    const calls = [];
    const x = col("n").map((n) => {
      calls.push(n);
      return n;
    });
    assert.deepEqual(
      await data
        .select(
          x,
          x.sum().over(w).alias("sum"),
          x.sum().add(1).over(w).alias("extra"),
          x
            .aggregate((v) => v.join(","))
            .over(w)
            .alias("members"),
          lag(x).over(w).alias("prev"),
        )
        .toColumns({ batchSize }),
      {
        n: [30, 4, 20, 10, 5],
        sum: [50, 9, 60, 30, 9],
        extra: [51, 10, 61, 31, 10],
        members: ["20,30", "4,5", "10,20,30", "10,20", "4,5"],
        prev: [20, null, 10, null, 4],
      },
    );
    assert.deepEqual(
      calls.sort((a, b) => a - b),
      [4, 5, 10, 20, 30],
    );
  }
});

test("each clipped window agrees with reducing its own slice", async () => {
  const values = [null, 1e16, 1, -1e16, null, 0, 1, 1, -2];
  const x = col("x");
  const expressions = [
    x.count(),
    countRows(),
    x.first(),
    x.last(),
    x.sum(),
    x.mean(),
    x.stddev(),
    x.min(),
    x.max(),
    x.countDistinct(),
    x.listAgg(),
    x.setAgg(),
    x.median(),
  ].map((e, i) => e.alias("v" + i));
  const data = fromColumns({ x: values });
  for (const rows of [
    [null, null],
    [null, -2],
    [null, 0],
    [null, 2],
    [-2, -1],
    [-2, 2],
    [0, 0],
    [1, 3],
    [3, null],
    [20, 30],
  ]) {
    const expected = [];
    for (let i = 0; i < values.length; i++) {
      const start = rows[0] == null ? 0 : Math.max(0, i + rows[0]);
      const end =
        rows[1] == null ? values.length : Math.max(0, i + rows[1] + 1);
      const frame = fromColumns({ x: values.slice(start, end) });
      expected.push(...(await frame.agg(expressions).collect()));
    }
    assert.deepEqual(
      await data
        .select(expressions.map((e) => e.over({ rows })))
        .collect({ batchSize: 2 }),
      expected,
      JSON.stringify(rows),
    );
  }
});

test("running frames retain independent list results and validate row bounds", async () => {
  const x = col("id");
  for (const rows of [[], [1], [0, 1, 2], [undefined, 1], [0.5, 1], [2, 1]]) {
    assert.throws(() => x.sum().over({ rows }), /window bounds/);
  }
  const { id } = await range(4)
    .select(x.listAgg().over({ rows: [null, -1] }))
    .toColumns();
  assert.deepEqual(id, [[], [0], [0, 1], [0, 1, 2]]);
});
