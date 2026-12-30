import assert from "node:assert/strict";
import test from "node:test";
import {
  coalesce,
  col,
  fromColumns,
  lag,
  lit,
  rowNumber,
  when,
} from "daft-typescript";

test("fallbacks run only on unresolved rows and preserve shared input vectors", async () => {
  const data = fromColumns({
    x: [0, null, 2, null, NaN],
    s: ["bad", "1", "bad", null, "bad"],
    t: ["bad", "bad", "bad", "3", "bad"],
    n: ["bad", "bad", "bad", "bad", "4"],
  });
  const x = col("x");
  for (const batchSize of [1, 2, 10]) {
    const seen = [];
    const fallback = col("s")
      .map((s) => {
        seen.push(s);
        return s;
      })
      .cast("int");
    const value = coalesce(x, fallback, col("t").cast("int"));
    assert.deepEqual(
      await data
        .select(
          x,
          value.alias("value"),
          x.fillNaN(col("n").cast("int")).alias("fixed"),
        )
        .toColumns({ batchSize }),
      {
        x: [0, null, 2, null, NaN],
        value: [0, 1, 2, 3, NaN],
        fixed: [0, null, 2, null, 4],
      },
    );
    assert.deepEqual(seen, ["1"]);
  }
  const invalid = lit("bad").cast("int");
  assert.deepEqual(
    await data.agg(col("x").count().fillNull(invalid)).collect(),
    [{ x: 3 }],
  );
  assert.deepEqual(
    await data
      .limit(1)
      .select(coalesce(null, false, invalid))
      .collect(),
    [{ literal: false }],
  );
  await assert.rejects(
    data.select(x.fillNull(invalid)).collect(),
    /Cannot cast/,
  );
});

test("branch selection keeps the full window and restricts ordinary row expressions", async () => {
  const data = fromColumns({
    t: [3, 1, 2, 4],
    value: [null, 10, 20, null],
    raw: ["bad", "1", "bad", "bad"],
  });
  const w = { orderBy: "t" };
  const first = rowNumber().over(w).eq(1);
  const previous = lag("value").over(w);
  const bad = lit("bad").cast("int");
  const q = data.select(
    when(first, col("raw").cast("int")).otherwise(previous).alias("choice"),
    col("value").fillNull(previous).alias("filled"),
    when(col("value").gt(0), rowNumber().over(w)).otherwise(bad).alias("rank"),
    coalesce(col("t"), bad.sum().over(w)).alias("safe"),
  );
  for (const batchSize of [1, 3, 10]) {
    assert.deepEqual(await q.toColumns({ batchSize }), {
      choice: [20, 1, 10, null],
      filled: [20, 10, 20, null],
      rank: [null, 1, 2, null],
      safe: [3, 1, 2, 4],
    });
  }
});

test("fallible operations after a window run only for selected results", async () => {
  const data = fromColumns({
    x: ["bad", "2", "bad", "4"],
    use: [false, false, true, false],
    n: [1, 1, null, 1],
  });
  const prior = lag("x").over().cast("int");
  assert.deepEqual(
    await data
      .select(
        when(col("use"), prior).otherwise(0).alias("choice"),
        col("n").fillNull(prior).alias("filled"),
        when(col("n").eq(1), 0).otherwise(prior).alias("nullable"),
      )
      .toColumns(),
    { choice: [0, 0, 2, 0], filled: [1, 1, 2, 1], nullable: [0, 0, null, 0] },
  );
  await assert.rejects(data.select(prior).collect(), /Cannot cast/);
});

test("a predicate and nested branches reuse the same evaluated values", async () => {
  let calls = 0;
  const shared = col("n").map((n) => {
    calls++;
    return n;
  });
  const selected = when(
    shared.gt(0),
    when(col("n").gt(1), shared).otherwise(1),
  ).otherwise(0);
  const data = fromColumns({ n: [0, 1, 2, 3] });
  assert.deepEqual(await data.select(selected).toColumns(), {
    n: [0, 1, 2, 3],
  });
  assert.equal(calls, 4);
});

test("boolean expressions evaluate only undecided rows and preserve null truth tables", async () => {
  const input = fromColumns({
    flag: [true, false, null, null, true, false],
    forAnd: ["true", "skip", "false", "true", null, "skip"],
    forOr: ["skip", "false", "true", "false", "skip", null],
  });
  const yes = col("flag").and(col("forAnd").cast("boolean")).alias("a");
  const no = col("flag").or(col("forOr").cast("boolean")).alias("b");
  for (const batchSize of [1, 3, 10]) {
    assert.deepEqual(await input.select(yes, no).toColumns({ batchSize }), {
      a: [true, false, false, null, null, false],
      b: [true, false, true, null, true, null],
    });
  }
  const bad = lit("bad").cast("boolean");
  assert.deepEqual(await input.select(lit(false).and(bad)).head(1), [
    { literal: false },
  ]);
  assert.deepEqual(await input.select(lit(true).or(bad)).head(1), [
    { literal: true },
  ]);
  await assert.rejects(
    input.select(lit(null).and(bad)).collect(),
    /Cannot cast/,
  );
  const first = rowNumber().over().eq(1);
  assert.deepEqual(await input.select(col("flag").or(first)).toColumns(), {
    flag: [true, false, null, null, true, false],
  });
});
