import assert from "node:assert/strict";
import test from "node:test";
import {
  RecordBatch,
  Table,
  field,
  schema,
  tableFromRows,
  tableToIPC,
} from "arrow-typescript";
import {
  col,
  fromColumns,
  fromRows,
  fromSource,
  lit,
  readArrow,
  readParquet,
} from "daft-typescript";

const data = [
  { id: -(1n << 63n), stop: "é", payload: null },
  { id: 9007199254740992n, stop: "e\u0301", payload: "" },
  { id: 9007199254740993n, stop: "東口", payload: "Mühle" },
  { id: (1n << 63n) - 1n, stop: "A\nB", payload: "🛞" },
];
const fields = schema([
  field("id", "int64", false),
  field("stop", "utf8", false),
  field("payload", "utf8"),
]);
const table = tableFromRows(data, fields);
const split = new Table(fields, [
  ...table.slice(0, 1).batches,
  ...table.slice(1).batches,
]);
for (const format of ["file", "stream"]) {
  test(
    "lazy Arrow " +
      format +
      " scans exact views and rechunks across record batches",
    async () => {
      const bytes = tableToIPC(split, format, {
        dictionaryColumns: ["stop"],
        compression: "lz4",
      });
      const backing = Buffer.alloc(bytes.length + 17, 0xff);
      backing.set(bytes, 7);
      for (const source of [
        backing.subarray(7, -10),
        Uint8Array.from(bytes).buffer,
      ]) {
        const frame = readArrow(source);
        assert.deepEqual(
          await Array.fromAsync(frame.intoBatches({ batchSize: 2 })),
          [data.slice(0, 2), data.slice(2)],
        );
        assert.deepEqual(
          await frame.select("payload", "id").collect({ batchSize: 1 }),
          data.map(({ payload, id }) => ({ payload, id })),
        );
        assert.deepEqual(
          await frame.select(lit(42).alias("x")).collect(),
          data.map(() => ({ x: 42 })),
        );
        assert.deepEqual(await frame.limit(0).toColumns(), {
          id: [],
          stop: [],
          payload: [],
        });
        await assert.rejects(
          frame.select("missing").collect(),
          /column|field/i,
        );
      }
      const invalid = readArrow(new Uint8Array(3));
      await assert.rejects(invalid.collect());
      const controller = new AbortController();
      controller.abort(new Error("cancel scan"));
      await assert.rejects(
        invalid.collect({ signal: controller.signal }),
        /cancel scan/,
      );
    },
  );
  test(
    "empty and zero-column Arrow " +
      format +
      " inputs preserve schema and cardinality",
    async () => {
      const empty = readArrow(tableToIPC(new Table(fields, []), format));
      assert.deepEqual(await empty.toColumns(), {
        id: [],
        stop: [],
        payload: [],
      });
      const blank = schema([]);
      const zero = readArrow(
        tableToIPC(new Table(blank, [new RecordBatch(blank, [], 3)]), format),
      );
      assert.deepEqual(await zero.collect({ batchSize: 2 }), [{}, {}, {}]);
    },
  );
}

const bad = (expr) =>
  expr.map(() => {
    throw Error("unused value");
  });
test("join selection prunes both sides and retains computed keys through nested lookups", async () => {
  const source = fromColumns({ k: [1, 2], v: [8, 9] }).withColumn(
    "slow",
    bad(col("k")),
  );
  const lookup = fromColumns({ key: [2, 3], v: ["a", "b"] }).withColumn(
    "discard",
    bad(col("key")),
  );
  const joined = source.join(lookup, {
    leftOn: col("k").add(1),
    rightOn: "key",
    suffix: "_r",
  });
  const nested = joined.join(
    fromColumns({ v_r: ["b", "a"], idx: [42, 21] }),
    "v_r",
  );
  assert.deepEqual(
    await nested.select("idx", "v", "k").collect({ batchSize: 1 }),
    [
      { idx: 21, v: 8, k: 1 },
      { idx: 42, v: 9, k: 2 },
    ],
  );
  await assert.rejects(joined.select("slow").collect(), /unused value/);
  await assert.rejects(joined.select("discard").collect(), /unused value/);
  await assert.rejects(joined.select("unknown").collect(), /Unknown column/);
  await assert.rejects(
    source
      .join(lookup, { leftOn: "lost", rightOn: "key" })
      .select("v")
      .collect(),
    /Unknown column/,
  );
});

test("coalesced keys retain right-only rows, nulls and exact types after projection", async () => {
  const left = fromColumns({
    id: [9007199254740992n, null],
    v: [1, 2],
  }).withColumn("unused", bad(col("v")));
  const right = fromColumns({
    id: [9007199254740993n, null],
    v: [3, 4],
  }).withColumn("skip", bad(col("v")));
  const q = left.join(right, { on: "id", how: "full", nullEqualsNull: true });
  assert.deepEqual(await q.select("right.v", "id").collect({ batchSize: 1 }), [
    { "right.v": null, id: 9007199254740992n },
    { "right.v": 4, id: null },
    { "right.v": 3, id: 9007199254740993n },
  ]);
  for (const [how, n] of [
    ["inner", 0],
    ["left", 2],
    ["right", 2],
    ["full", 4],
    ["outer", 4],
    ["semi", 0],
    ["anti", 2],
  ]) {
    const df = left.join(right, { on: "id", how });
    assert.equal(await df.select(lit(0).alias("x")).countRows(), n, how);
  }
  assert.equal(
    await left.crossJoin(right).select(lit("ok").alias("tag")).countRows(),
    4,
  );
});

test("Arrow exact keys survive joins that collide with object property names", async () => {
  const left = readArrow(tableToIPC(split, "stream")).select(
    "id",
    "stop",
    "payload",
  );
  const right = fromColumns({
    id: data.map((r) => r.id).reverse(),
    ["__proto__"]: [4, 3, 2, 1],
    constructor: ["a", "b", "c", "d"],
  });
  assert.deepEqual(
    await left
      .join(right, "id")
      .select("stop", "__proto__", "constructor")
      .collect(),
    data.map(({ stop }, i) => ({
      stop,
      ["__proto__"]: i + 1,
      constructor: "dcba"[i],
    })),
  );
});

test("one-shot schemas keep the original lookup order and duplicate matches", async () => {
  let opened = 0;
  const source = fromSource(function* () {
    opened++;
    yield { a: 1, b: 2 };
    yield { a: 3, b: 4 };
  });
  const result = source.join(
    fromRows([
      { a: 1, b: 10 },
      { a: 1, b: 11 },
    ]),
    { on: "a", how: "left" },
  );
  assert.deepEqual(
    await result.select("right.b", "a").collect({ batchSize: 1 }),
    [
      { "right.b": 10, a: 1 },
      { "right.b": 11, a: 1 },
      { "right.b": null, a: 3 },
    ],
  );
  assert.equal(opened, 1);
});

test("an empty listing retains the entire unmatched right row", async () => {
  const rows = [{ id: 9007199254740993n, label: "東口" }];
  const df = readParquet([]).join(fromRows(rows), { on: "id", how: "full" });
  assert.deepEqual(await df.collect(), rows);
  assert.deepEqual(await df.select("id").collect(), [{ id: rows[0].id }]);
});
