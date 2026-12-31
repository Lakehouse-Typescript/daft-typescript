import test from "node:test";
import assert from "node:assert/strict";
import {
  col,
  fromColumns,
  fromSource,
  fromQueryStream,
  range,
  rowNumber,
  sql,
} from "daft-typescript";

function cursor(events, rows) {
  return fromQueryStream(() => ({
    columns: ["id", "v"],
    rows: (async function* () {
      try {
        for (let i = 0; i < rows; i++) {
          events.push(i);
          yield [i, i * 2];
        }
        throw Error("read past the preview");
      } finally {
        events.push("closed");
      }
    })(),
  }));
}

test("previews stop before an extra pull, even partway through a batch", async () => {
  for (const batchSize of [1, 2, 3, 4, 10]) {
    const events = [];
    const page = cursor(events, 5).select("v").offset(1).offset(1).limit(3);
    assert.deepEqual(await page.toColumns({ batchSize }), { v: [4, 6, 8] });
    assert.deepEqual(events, [0, 1, 2, 3, 4, "closed"]);
    let reads = 0;
    const source = fromSource(function* () {
      for (let i = 0; i < 5; i++) {
        reads++;
        yield { i };
      }
      throw Error("unwanted pull");
    });
    assert.deepEqual(
      await source
        .withColumn("x", col("i").add(1))
        .limit(8)
        .limit(5)
        .select("x")
        .toColumns({ batchSize }),
      { x: [1, 2, 3, 4, 5] },
    );
    assert.equal(reads, 5);
  }
});

test("a preview keeps its exact boundary through inferred schemas", async () => {
  for (const edit of [
    (d) => d.rename({ id: "k" }).drop("v"),
    (d) => d.concat(fromColumns({ id: [], v: [] })),
    (d) => d.unionAllByName(range(1)),
    (d) => sql("SELECT * FROM d UNION ALL SELECT * FROM d LIMIT 5", { d }),
  ]) {
    const events = [];
    const output = edit(cursor(events, 5)).limit(5);
    assert.equal((await output.collect({ batchSize: 3 })).length, 5);
    assert.deepEqual(events, [0, 1, 2, 3, 4, "closed"]);
  }
});

test("a partial page reads only the remaining rows of an inferred second branch", async () => {
  const first = fromColumns({ id: [-2, -1], v: [-4, -2] });
  for (const append of [
    (d) => first.concat(d),
    (d) => first.unionAllByName(d),
    (d) => sql("SELECT * FROM a UNION ALL SELECT * FROM b", { a: first, b: d }),
  ]) {
    for (const batchSize of [2, 4, 16]) {
      const events = [];
      const result = append(cursor(events, 3)).limit(5).select("id");
      assert.deepEqual(await result.toColumns({ batchSize }), {
        id: [-2, -1, 0, 1, 2],
      });
      assert.deepEqual(events, [0, 1, 2, "closed"]);
    }
  }
});

test("hash joins index one right batch at a time, including duplicate and null keys", async () => {
  for (const how of ["inner", "semi", "anti", "full"]) {
    let consumed = 0;
    const right = fromSource(function* () {
      for (const k of [1, 1, 2, null, 1, 4]) {
        yield { k };
        if (k === null) {
          assert.equal(consumed, 4);
        }
      }
    });
    const key = col("k").map(
      (v) => {
        consumed++;
        return v;
      },
      { skipNulls: false },
    );
    const result = range(3).join(right, { leftOn: "id", rightOn: key, how });
    const expected = {
      inner: [1, 1, 1, 2],
      semi: [1, 2],
      anti: [0],
      full: [0, 1, 1, 1, 2, null, null],
    };
    assert.deepEqual(await result.select("id").toColumns({ batchSize: 2 }), {
      id: expected[how],
    });
    assert.equal(consumed, 6);
  }
});

test("full joins coalesce the source key even when its alias names a payload column", async () => {
  const left = fromColumns({ id: [1], label: ["left"] });
  const right = fromColumns({ id: [1, 2], label: ["match", "extra"] });
  const joined = left.join(right, {
    on: col("id").alias("label"),
    how: "full",
  });
  assert.deepEqual(await joined.collect({ batchSize: 1 }), [
    { id: 1, label: "left", "right.label": "match" },
    { id: 2, label: null, "right.label": "extra" },
  ]);
});

test("projecting a computed join keeps both original key values", async () => {
  const left = fromColumns({ shop: [1], id: [-2] });
  const right = fromColumns({ shop: [1, 2], id: [2, -2] });
  const joined = left.join(right, { on: ["shop", col("id").abs()] });
  assert.deepEqual(await joined.columnNames(), ["shop", "id", "right.id"]);
  assert.deepEqual(await joined.select("id", "right.id").collect(), [
    { id: -2, "right.id": 2 },
  ]);
});

test("a preview preserves every input needed for filters, aggregates, windows, and caches", async () => {
  const input = fromSource(function* () {
    for (let i = 0; i < 8; i++) {
      yield { i };
    }
  });
  assert.deepEqual(await input.filter(col("i").gt(5)).head(2), [
    { i: 6 },
    { i: 7 },
  ]);
  assert.deepEqual(await input.agg(col("i").sum()).head(1), [{ i: 28 }]);
  assert.deepEqual(await input.select(col("i").sum().over()).head(1), [
    { i: 28 },
  ]);
  const cached = input.cache();
  await cached.head(1);
  assert.equal(await cached.countRows(), 8);
});

test("name discovery skips predicates, sorts and join indexes", async () => {
  const bad = col("id").map(() => assert.fail("unexpected value evaluation"));
  const wrappers = [
    [(d) => d.filter(bad)],
    [(d) => d.sort(bad)],
    [(d) => d.sort(bad).limit(2)],
    [(d) => d.join(range(3), { on: bad }), ["id", "v", "right.id"]],
    [(d) => range(3).join(d, { on: bad }), ["id", "right.id", "v"]],
    [(d) => d.joinAsof(range(3), { on: "id" })],
    [(d) => range(3).joinAsof(d, { on: "id" })],
    [(d) => d.dropNull().offset(2).sample(0.5, 10)],
  ];
  for (const [build, names = ["id", "v"]] of wrappers) {
    let closed = 0,
      pulls = 0;
    const input = fromSource(function* () {
      try {
        pulls++;
        yield { id: 0, v: [] };
        assert.fail("expected only the first row");
      } finally {
        closed++;
      }
    });
    const result = build(input);
    assert.deepEqual(await result.columnNames(), names, result.explain());
    assert.deepEqual([pulls, closed], [1, 1]);
  }
});

test("early returns and failures cancel pending batch callbacks and await cleanup", async () => {
  for (const fail of [false, true]) {
    const cleaned = [];
    const controller = new AbortController();
    const failure = Error("first batch failed");
    const frame = range(8).mapBatches(
      async (rows, signal) => {
        const id = rows[0].id;
        if (id === 0) {
          if (fail) {
            throw failure;
          }
          return rows;
        }
        await new Promise((resolve) => {
          const timer = setTimeout(resolve, 250);
          signal?.addEventListener(
            "abort",
            () => {
              clearTimeout(timer);
              resolve();
            },
            { once: true },
          );
        });
        await new Promise((resolve) => setImmediate(resolve));
        if (signal?.aborted) {
          cleaned.push(id);
          signal.throwIfAborted();
        }
        return rows;
      },
      { batchSize: 1, concurrency: 3 },
    );
    const preview = frame.limit(1).collect({ signal: controller.signal });
    if (fail) {
      await assert.rejects(preview, (error) => error === failure);
    } else {
      assert.deepEqual(await preview, [{ id: 0 }]);
    }
    assert.deepEqual(cleaned, [1, 2]);
    assert.equal(controller.signal.aborted, false);
  }
});

test("cancelling a concurrent batch action preserves the caller's reason", async () => {
  const controller = new AbortController();
  const reason = new Error("cancel action");
  const frame = range(4).mapBatches(
    async ([row], signal) => {
      if (row.id === 1) {
        controller.abort(reason);
      }
      if (!signal.aborted) {
        await new Promise((resolve) =>
          signal.addEventListener("abort", resolve, { once: true }),
        );
      }
      throw Error("transport shut down");
    },
    { batchSize: 1, concurrency: 2 },
  );
  await assert.rejects(
    frame.collect({ signal: controller.signal }),
    (error) => error === reason,
  );
});

test("dynamic batch schemas come from the first output and declared schemas stay lazy", async () => {
  const events = [];
  const input = cursor(events, 2).withColumn("plus", col("id").add(1));
  const mapped = input.mapBatches((rows) =>
    rows.filter((r) => r.id === 1).map((r) => ({ value: r.plus })),
  );
  assert.deepEqual(await mapped.columnNames(), ["value"]);
  assert.deepEqual(events, [0, 1, "closed"]);
  const declared = input.mapBatches(assert.fail, { columns: ["result"] });
  assert.deepEqual(await declared.columnNames(), ["result"]);
  assert.deepEqual(events, [0, 1, "closed"]);
});

test("ordered previews stay bounded through row projections and renames", async () => {
  const full = range(100)
    .sort(col("id").mod(5), true)
    .select(col("id").add(10).alias("score"))
    .rename({ score: "total" });
  const page = full.offset(3).select("total").limit(4);
  assert.match(page.explain(), /Top 7/);
  assert.deepEqual(
    await page.collect({ batchSize: 2 }),
    (await full.collect()).slice(3, 7),
  );
  const ranked = range(100)
    .sort("id", true)
    .select(rowNumber().over({ orderBy: "id" }))
    .limit(1);
  assert.deepEqual(await ranked.collect(), [{ row_number: 100 }]);
});

test("counts discard ordering and keep filters, offsets, and limits", async () => {
  const key = col("id").map(() => assert.fail("count evaluated a sort key"));
  const frame = range(11).filter(col("id").gt(2)).sort(key);
  for (const batchSize of [1, 3, 20]) {
    const opts = { batchSize };
    assert.equal(await frame.countRows(opts), 8);
    assert.equal(
      await frame.select("id").offset(3).limit(4).countRows(opts),
      4,
    );
    assert.equal(await frame.offset(6).limit(7).countRows(opts), 2);
    assert.deepEqual(await frame.limit(4).count().collect(opts), [
      { count: 4 },
    ]);
  }
  await assert.rejects(frame.head(1), /count evaluated a sort key/);
  const events = [];
  assert.equal(
    await cursor(events, 5).sort(key).limit(5).countRows({ batchSize: 3 }),
    5,
  );
  assert.deepEqual(events, [0, 1, 2, 3, 4, "closed"]);
});

test("implicit grouped schemas skip key evaluation on inferred inputs", async () => {
  const key = col("id").map(() =>
    assert.fail("schema evaluated a grouping key"),
  );
  const source = fromSource(function* () {
    yield { id: 1, amount: 2 };
    assert.fail("schema scanned more than one row");
  });
  assert.deepEqual(await source.groupBy(key).sum().columnNames(), [
    "id",
    "amount",
  ]);
});

test("counts and selected reductions skip unused expressions but keep all grouping keys", async () => {
  const data = fromColumns({ k: ["a", "b", "a"], v: [1, 2, 3] }).withColumn(
    "unused",
    col("v").map(() => assert.fail("unused")),
  );
  assert.equal(await data.countRows(), 3);
  assert.equal(await data.filter(col("v").gt(1)).countRows(), 2);
  for (const drop of [
    col("unused").sum(),
    col("unused").aggregate(assert.fail),
  ]) {
    const totals = data.groupBy("k").agg(col("v").sum(), drop);
    assert.deepEqual(await totals.select("v").toColumns({ batchSize: 1 }), {
      v: [4, 2],
    });
    assert.equal(await totals.countRows(), 2);
    assert.deepEqual(await totals.select("k").collect(), [
      { k: "a" },
      { k: "b" },
    ]);
    await assert.rejects(totals.collect(), /unused/);
  }
  const result = sql(
    "SELECT k, SUM(v) AS s, SUM(unused) AS skipped FROM data GROUP BY k HAVING SUM(v)>2",
    { data },
  );
  assert.deepEqual(await result.select("k").collect(), [{ k: "a" }]);
  assert.deepEqual(
    await data.agg(col("v").sum(), col("unused").sum()).select("v").collect(),
    [{ v: 6 }],
  );
  assert.equal(await data.limit(0).agg(col("unused").sum()).countRows(), 1);
});

test("grouped aggregates reuse the values that formed each group", async () => {
  const data = fromColumns({ n: [5, 6, null, 7, 8] });
  for (const batchSize of [1, 2, 16]) {
    let calls = 0;
    const id = col("n").map(() => ++calls, { concurrency: 1 });
    const report = data
      .groupBy(id.mod(2).alias("parity"))
      .agg(
        id.sum().alias("total"),
        id.aggregate((ids) => ids).alias("members"),
      );
    const totals = await report
      .select("parity", "total")
      .collect({ batchSize });
    assert.equal(calls, 4);
    calls = 0;
    const rows = await report.collect({ batchSize });
    assert.deepEqual(rows, [
      { parity: 1, total: 4, members: [1, 3] },
      { parity: 0, total: 6, members: [2, 4] },
      { parity: null, total: null, members: [null] },
    ]);
    assert.equal(calls, 4);
    assert.deepEqual(
      rows.map(({ parity, total }) => ({ parity, total })),
      totals,
    );
  }
});

test("composed reductions keep batch positions from the grouping key", async () => {
  const position = col("id").mapBatches((values) => values.map((_, i) => i));
  const result = await range(5)
    .groupBy(position.alias("slot"))
    .agg(position.sum().add(1).alias("score"))
    .collect({ batchSize: 3 });
  assert.deepEqual(result, [
    { slot: 0, score: 1 },
    { slot: 1, score: 3 },
    { slot: 2, score: 3 },
  ]);
});
