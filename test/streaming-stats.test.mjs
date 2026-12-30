import assert from "node:assert/strict";
import test from "node:test";
import { col, fromColumns, fromSource, range, sql } from "daft-typescript";

test("schema inference merges nullable fields, numeric types and shapes across batches", async () => {
  const data = fromColumns({
    v: [null, 1, 1.5, 2],
    m: [1, 1, "x", null],
    same: [new Float32Array(3), null, new Float64Array(3), null],
    different: [null, new Float32Array(2), new Float32Array(3), null],
    blank: [null, null, null, null],
  });
  const fields = [
    { name: "v", type: "float", nullable: true },
    { name: "m", type: "mixed", nullable: true },
    { name: "same", type: "embedding", nullable: true, shape: [3] },
    { name: "different", type: "embedding", nullable: true },
    { name: "blank", type: "null", nullable: true },
  ];
  for (const batchSize of [1, 2, 5]) {
    assert.deepEqual(await data.schema({ batchSize }), fields);
    assert.deepEqual(
      await data.describe().collect({ batchSize }),
      fields.map(({ name, type }) => ({ column_name: name, type })),
    );
    const [v, m, same, different, blank] = await data
      .summarize()
      .collect({ batchSize });
    assert.deepEqual(v, {
      column: "v",
      type: "float",
      min: 1,
      max: 2,
      count: 3,
      count_nulls: 1,
      count_distinct: 3,
    });
    for (const row of [m, same, different, blank]) {
      assert.deepEqual(
        [row.min, row.max, row.count_distinct],
        [null, null, null],
      );
    }
    assert.deepEqual(
      [m.count, same.count, different.count, blank.count],
      [3, 2, 2, 0],
    );
  }
  assert.deepEqual(
    await data.limit(0).schema(),
    fields.map(({ name }) => ({ name, type: "null", nullable: true })),
  );
});

test("inspection respects execution options, cancellation and one-shot input", async () => {
  const controller = new AbortController();
  const source = fromSource(function* (ctx) {
    assert.equal(ctx.batchSize, 1);
    yield { x: 1 };
    controller.abort(new Error("stop inspection"));
    yield { x: 2 };
  });
  await assert.rejects(
    source.schema({ batchSize: 1, signal: controller.signal }),
    /stop inspection/,
  );
  let runs = 0;
  const input = fromSource(function* () {
    runs++;
    for (const x of [2n, null, 4n, 2n]) {
      yield { x };
    }
  });
  assert.deepEqual(await input.summarize().collect({ batchSize: 1 }), [
    {
      column: "x",
      type: "bigint",
      min: 2n,
      max: 4n,
      count: 3,
      count_nulls: 1,
      count_distinct: 2,
    },
  ]);
  assert.equal(runs, 1);
});

test("ordered pages bound the heap and preserve tie order through multiple offsets", async () => {
  const input = range(80).withColumn(
    "k",
    col("id").map((n) => (n % 5 ? n % 3 : null)),
  );
  const sorted = input.sort("k", { desc: true, nullsFirst: false });
  const expected = await sorted.collect();
  const page = sorted.offset(3).offset(4).limit(6);
  assert.match(page.explain(), /Top 13/);
  const query = sql(
    "select id,k from data order by k desc nulls last limit 6 offset 7",
    { data: input },
  );
  assert.match(query.explain(), /Top 13/);
  for (const batchSize of [1, 5, 100]) {
    for (const frame of [page, query]) {
      assert.deepEqual(
        await frame.collect({ batchSize }),
        expected.slice(7, 13),
      );
    }
  }
  assert.deepEqual(
    await sorted.offset(Number.MAX_SAFE_INTEGER).limit(1).collect(),
    [],
  );
  assert.deepEqual(await sorted.offset(3).limit(0).collect(), []);
});
