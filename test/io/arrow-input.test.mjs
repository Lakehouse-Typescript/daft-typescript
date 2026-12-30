import assert from "node:assert/strict";
import test from "node:test";
import {
  RecordBatch,
  Table,
  field,
  recordBatchFromArrays,
  schema,
  tableFromIPC,
  tableToIPC,
  timestamp,
} from "arrow-typescript";
import { col, fromArrow, readArrow } from "daft-typescript";

const fields = schema(
  [
    field("id", "uint64", true, { tag: "exact" }),
    field("day", "date32"),
    field("when", timestamp("ms", "UTC")),
    field("count", "int32", false),
    field("label", "utf8"),
  ],
  { origin: "frame" },
);
const input = recordBatchFromArrays(
  {
    id: [null, 18446744073709551615n, 9007199254740993n],
    day: [null, -1, 1],
    when: [null, -1n, 1n],
    count: [1, 2, 3],
    label: [null, "東京", ""],
  },
  fields,
);
const parts = [input.slice(0, 1), input.slice(1)];
const table = new Table(fields, parts);
const renamed = schema(
  [fields.fields[2], { ...fields.fields[0], name: "key" }],
  fields.metadata,
);

test("tables, batches and IPC scans preserve null-first fields, metadata and typed empty pages", async () => {
  for (const frame of [
    fromArrow(table),
    fromArrow(input),
    fromArrow(() => parts),
    readArrow(tableToIPC(table, "file", { dictionaryColumns: ["label"] })),
    readArrow(tableToIPC(table, "stream")),
  ]) {
    const records = await Array.fromAsync(
      frame.intoArrowBatches({ batchSize: 1 }),
    );
    assert.deepEqual(
      records.map((b) => b.numRows),
      [1, 1, 1],
    );
    for (const b of records) {
      assert.deepEqual(b.schema, fields);
    }
    assert.deepEqual(
      records.flatMap((b) => b.toArray()),
      table.toArray(),
    );
    const projection = frame.select("when", col("id").alias("key"));
    for (const empty of [
      projection.limit(0),
      projection.offset(10),
      projection.filter(col("key").eq(0n)),
    ]) {
      const result = await empty.toArrow();
      assert.deepEqual(result.schema, renamed);
      assert.equal(result.numRows, 0);
      const batches = await Array.fromAsync(empty.intoArrowBatches());
      assert.deepEqual(
        batches.map((b) => b.numRows),
        [0],
      );
      assert.deepEqual(batches[0].schema, renamed);
      const stream = await Array.fromAsync(empty.toArrowStream());
      assert.deepEqual(tableFromIPC(Buffer.concat(stream)).schema, renamed);
    }
  }
  assert.deepEqual(
    (await fromArrow(new Table(fields, [])).toArrow()).schema,
    fields,
  );
});

test("direct projections borrow vectors across records and never access unused cells", async () => {
  const records = [input.slice(0, 1), input.slice(1)];
  for (const b of records) {
    b.getChild("label").get = () => assert.fail("unexpected cell read");
    b.get = () => assert.fail("unexpected row read");
  }
  const data = new Table(fields, records);
  data.toArray = () => assert.fail("unexpected table materialization");
  const projected = fromArrow(data).select("when", col("id").alias("key"));
  const out = await projected.toArrow();
  assert.deepEqual(out.schema, renamed);
  assert.deepEqual(
    out.batches.map((b) => b.numRows),
    [1, 2],
  );
  for (const [i, b] of out.batches.entries()) {
    assert.equal(b.getChild("when"), records[i].getChild("when"));
    assert.equal(b.getChild("key"), records[i].getChild("id"));
  }
  assert.deepEqual(await projected.offset(1).limit(1).collect(), [
    { when: -1n, key: 18446744073709551615n },
  ]);
  const wide = recordBatchFromArrays({ id: new BigInt64Array(2048) });
  const whole = await fromArrow(wide).select("id").toArrow();
  assert.equal(whole.batches[0].getChild("id"), wide.getChild("id"));
  assert.deepEqual(
    (
      await Array.fromAsync(
        fromArrow(wide).intoArrowBatches({ batchSize: 512 }),
      )
    ).map((b) => b.numRows),
    [512, 512, 512, 512],
  );
  const countOnly = await fromArrow(new RecordBatch(schema([]), [], 4))
    .limit(2)
    .toArrow();
  assert.equal(countOnly.numRows, 2);
  assert.equal(countOnly.numCols, 0);
});

test("filtered and ordered rows retain source field types, while computed replacements infer their own", async () => {
  const frame = fromArrow(table);
  for (const plan of [
    frame.filter(col("count").gt(1)),
    frame.sort("count"),
    frame.sort("count").limit(2),
    frame.cache(),
  ]) {
    const result = await plan.toArrow();
    assert.deepEqual(result.schema, fields);
    assert.deepEqual(result.toArray(), await plan.collect());
  }
  const replaced = await frame
    .withColumn("count", col("count").map(String))
    .toArrow();
  assert.deepEqual(
    replaced.schema.fields.slice(0, 3),
    fields.fields.slice(0, 3),
  );
  assert.equal(replaced.schema.fields[3].type, "utf8");
  assert.deepEqual(
    replaced.toArray().map((row) => row.count),
    ["1", "2", "3"],
  );
  const empty = await frame
    .select("id", col("count").map(String).alias("text"))
    .limit(0)
    .toArrow();
  assert.deepEqual(empty.schema.fields[0], fields.fields[0]);
  const explicit = schema([field("count", "float64")]);
  assert.deepEqual(
    (await frame.select("count").toArrow({ schema: explicit })).schema,
    explicit,
  );
});

test("an Arrow factory is reopened per action, observes demand and closes after a preview or cancellation", async () => {
  let pulls = 0,
    closed = 0;
  const frame = fromArrow(async function* ({ batchSize, signal }) {
    assert.ok(batchSize > 0);
    signal?.throwIfAborted();
    try {
      pulls++;
      yield parts[0];
      pulls++;
      throw new Error("read ahead");
    } finally {
      closed++;
    }
  });
  assert.equal(pulls, 0);
  assert.deepEqual(await frame.limit(1).collect(), [input.get(0)]);
  assert.deepEqual([pulls, closed], [1, 1]);
  assert.deepEqual((await frame.limit(0).toArrow()).schema, fields);
  assert.deepEqual([pulls, closed], [2, 2]);
  const controller = new AbortController();
  const out = frame.intoArrowBatches({ signal: controller.signal });
  assert.equal((await out.next()).value, parts[0]);
  controller.abort(new Error("cancel preview"));
  await assert.rejects(out.next(), /cancel preview/);
  assert.deepEqual([pulls, closed], [3, 3]);
});

test("schema changes fail even in a projected-away or empty record", async () => {
  const frame = fromArrow(() => [
    input,
    input.select(["count"]).slice(0, 0),
  ]).select("count");
  await assert.rejects(frame.collect(), /schema changed/);
  await assert.rejects(fromArrow(() => []).collect(), /zero-row record batch/);
});
