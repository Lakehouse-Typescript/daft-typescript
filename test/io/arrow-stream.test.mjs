import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import {
  decimal,
  field,
  fixedSizeList,
  readIPCStream,
  schema,
  tableFromIPC,
  timestamp,
} from "arrow-typescript";
import {
  col,
  fromColumns,
  fromQueryStream,
  fromRows,
  fromSource,
  intoArrowBatches,
  range,
  readArrow,
  toArrowStream,
  writeArrow,
} from "daft-typescript";

const fields = schema(
  [
    field("id", "int64", false),
    field("amount", decimal(20, 4)),
    field("label", "utf8"),
    field("embedding", fixedSizeList("float32", 3, false)),
    field("created", timestamp("us", "UTC")),
  ],
  { source: "orders" },
);
const orders = [
  {
    id: 9007199254740993n,
    amount: 12345678901234567890n,
    label: null,
    embedding: [1, 0, 0],
    created: -1n,
  },
  {
    id: 9007199254740994n,
    amount: -1n,
    label: "Lima",
    embedding: null,
    created: 0n,
  },
  {
    id: 9007199254740995n,
    amount: null,
    label: "Oslo",
    embedding: [0, 0.25, 1],
    created: 1767225600123456n,
  },
];
const decode = async (chunks) =>
  tableFromIPC(Buffer.concat(await Array.fromAsync(chunks)));

test("one IPC stream preserves an explicit schema and dictionaries across batches", async () => {
  const source = fromRows(orders);
  for (const compression of [undefined, "lz4", "zstd"]) {
    const stream = toArrowStream(source, {
      schema: fields,
      batchSize: 1,
      compression,
      dictionaryColumns: ["label"],
    });
    const batches = await Array.fromAsync(readIPCStream(stream));
    assert.deepEqual(
      batches.map((b) => b.numRows),
      [1, 1, 1],
    );
    assert.deepEqual(
      batches.flatMap((b) => b.toArray()),
      orders,
    );
    for (const batch of batches) {
      assert.deepEqual(batch.schema, fields);
    }
  }
  const batches = await Array.fromAsync(
    intoArrowBatches(source, { schema: fields, batchSize: 2 }),
  );
  assert.deepEqual(
    batches.map((b) => b.numRows),
    [2, 1],
  );
  assert.deepEqual(
    batches.flatMap((b) => b.toArray()),
    orders,
  );
  assert.ok(batches.every((b) => b.schema === fields));
});

test("inference skips empty batches and fixes embedding width and timestamp units", async () => {
  const frame = fromRows([
    { id: 1, time: null, vec: null },
    { id: 2, time: new Date(-1), vec: new Float32Array([1, 0]) },
    { id: 3, time: null, vec: null },
    { id: 4, time: new Date(123), vec: new Float32Array([0, 1]) },
  ]).filter(col("id").gt(1));
  const table = await decode(frame.toArrowStream({ batchSize: 1 }));
  assert.deepEqual(table.toArray(), [
    { id: 2, time: -1n, vec: [1, 0] },
    { id: 3, time: null, vec: null },
    { id: 4, time: 123n, vec: [0, 1] },
  ]);
  assert.deepEqual(table.schema.fields[1].type, timestamp("ms", "UTC"));
  assert.deepEqual(
    table.schema.fields[2].type,
    fixedSizeList("float32", 2, false),
  );
  const micros = schema([field("time", timestamp("us", "UTC"))]);
  const dates = fromColumns({ time: [new Date(-1), null, 1234567n] });
  const got = await decode(
    dates.toArrowStream({ schema: micros, batchSize: 1 }),
  );
  assert.deepEqual(got.toArray(), [
    { time: -1000n },
    { time: null },
    { time: 1234567n },
  ]);
  assert.deepEqual(
    (await dates.toArrow({ schema: micros })).toArray(),
    got.toArray(),
  );
  await assert.rejects(
    decode(
      dates.toArrowStream({ schema: schema([field("time", timestamp("s"))]) }),
    ),
    /whole seconds/,
  );
});

test("packed vectors retain validity across bitmap bytes and copy source values", async () => {
  const rows = Array.from({ length: 19 }, (_, i) => ({
    id: BigInt(i),
    v:
      i === 0 || i === 7 || i === 8 || i === 18
        ? null
        : new Float32Array([i, -i, i / 4]),
  }));
  const frame = fromRows(rows);
  const declared = schema([
    field("v", fixedSizeList("float32", 3, false)),
    field("id", "int64", false),
  ]);
  const table = await decode(
    frame.toArrowStream({ schema: declared, batchSize: 17 }),
  );
  const expected = rows.map(({ id, v }) => ({ v: v && Array.from(v), id }));
  const [batch] = await Array.fromAsync(
    frame.intoArrowBatches({ embeddings: { v: 3 } }),
  );
  rows[1].v[0] = 33;
  assert.deepEqual(table.schema, declared);
  assert.deepEqual(table.toArray(), expected);
  assert.deepEqual(batch.toArray(), expected);
});

test("empty scans carry their schema in one typed batch or just the IPC header", async () => {
  const empty = fromRows([]);
  const a = await decode(empty.toArrowStream({ schema: fields }));
  assert.deepEqual(a.schema, fields);
  assert.deepEqual(a.batches, []);
  const typed = await Array.fromAsync(
    empty.intoArrowBatches({ schema: fields }),
  );
  assert.equal(typed.length, 1);
  assert.equal(typed[0].numRows, 0);
  assert.equal(typed[0].schema, fields);
  const filtered = range(5).filter(col("id").gt(10));
  const batches = await Array.fromAsync(
    filtered.intoArrowBatches({ batchSize: 1 }),
  );
  assert.equal(batches.length, 1);
  assert.equal(batches[0].numRows, 0);
  assert.deepEqual(batches[0].schema.fields, [field("id", "null")]);
  const b = await decode(
    fromColumns({ vec: [] }).toArrowStream({ embeddings: { vec: 3 } }),
  );
  assert.deepEqual(b.schema.fields, [
    field("vec", fixedSizeList("float32", 3, false)),
  ]);
  assert.equal(b.batches.length, 0);
  const c = await decode(fromRows([{}, {}]).toArrowStream({ batchSize: 1 }));
  assert.equal(c.numRows, 2);
  assert.deepEqual(c.toArray(), [{}, {}]);
});

function cursor() {
  const state = { opened: 0, pulled: 0, closed: 0 };
  const frame = fromQueryStream(async ({ signal }) => {
    state.opened++;
    return {
      columns: ["id"],
      rows: (async function* () {
        try {
          while (true) {
            signal?.throwIfAborted();
            yield { id: BigInt(++state.pulled) };
          }
        } finally {
          state.closed++;
        }
      })(),
    };
  });
  return { frame, state };
}

test("explicit schema can be sent before opening a cursor, and closing after inference releases it", async () => {
  const { frame, state } = cursor();
  const explicit = frame.toArrowStream({
    schema: schema([field("id", "int64")]),
  });
  assert.ok((await explicit.next()).value.byteLength);
  await explicit.return();
  assert.equal(state.opened, 0);
  const inferred = frame.toArrowStream({ batchSize: 2 });
  assert.equal(state.pulled, 0);
  assert.ok((await inferred.next()).value.byteLength);
  assert.equal(state.pulled, 2);
  await inferred.return();
  assert.deepEqual(state, { opened: 1, pulled: 2, closed: 1 });
});

test("pausing a stream keeps only the current batch in flight and early exit closes the cursor", async () => {
  const { frame, state } = cursor();
  for await (const batch of readIPCStream(
    frame.toArrowStream({ batchSize: 3 }),
  )) {
    assert.deepEqual(batch.toArray(), [{ id: 1n }, { id: 2n }, { id: 3n }]);
    await new Promise((resolve) => setImmediate(resolve));
    assert.equal(state.pulled, 3);
    break;
  }
  assert.equal(state.closed, 1);
  for await (const batch of frame.intoArrowBatches({ batchSize: 1 })) {
    assert.deepEqual(batch.toArray(), [{ id: 4n }]);
    break;
  }
  assert.deepEqual(state, { opened: 2, pulled: 4, closed: 2 });
});

test("aborting between IPC chunks stops the cursor before the next pull", async () => {
  const { frame, state } = cursor();
  const controller = new AbortController();
  const stream = frame.toArrowStream({
    batchSize: 2,
    signal: controller.signal,
  });
  await stream.next();
  await stream.next();
  controller.abort(new Error("upload cancelled"));
  await assert.rejects(stream.next(), /upload cancelled/);
  assert.deepEqual(state, { opened: 1, pulled: 2, closed: 1 });
  await assert.rejects(
    frame.toArrowStream({ signal: controller.signal }).next(),
    /upload cancelled/,
  );
  assert.equal(state.opened, 1);
});

test("late shape or schema changes stop the stream and release the source", async () => {
  let closed = 0;
  for (const value of [[1], [0, Infinity], [NaN, 1], [1e60, 1]]) {
    const frame = fromSource(async function* () {
      try {
        yield { v: [0, 1] };
        yield { v: value };
      } finally {
        closed++;
      }
    });
    await assert.rejects(
      decode(frame.toArrowStream({ batchSize: 1, embeddings: { v: 2 } })),
      /Expected 2 finite values/,
    );
  }
  assert.equal(closed, 4);
  await assert.rejects(
    decode(
      fromRows([{ name: null }, { name: "A" }]).toArrowStream({ batchSize: 1 }),
    ),
    /null/i,
  );
  await assert.rejects(
    decode(
      fromRows([
        { details: [{ id: 1 }] },
        { details: [{ id: 2, extra: 3 }] },
      ]).toArrowStream({ batchSize: 1 }),
    ),
    /extra/,
  );
  await assert.rejects(
    range(1)
      .toArrowStream({ schema: fields, embeddings: { v: 2 } })
      .next(),
    /schema or embedding/,
  );
  await assert.rejects(
    range(1).toArrowStream({ batchSize: 0 }).next(),
    /batchSize/,
  );
});

test("atomic stream files preserve the previous output after a late error", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "daft-arrow-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "out.arrow");
  const source = fromRows(orders);
  await source.writeArrow(path, {
    schema: fields,
    batchSize: 2,
    format: "stream",
    compression: "lz4",
  });
  assert.deepEqual(await readArrow(path).collect(), orders);
  const before = await readFile(path);
  assert.deepEqual(
    tableFromIPC(before).batches.map((b) => b.numRows),
    [2, 1],
  );
  const bad = fromRows([{ v: [1, 2] }, { v: [1] }]);
  await assert.rejects(
    writeArrow(bad, path, {
      batchSize: 1,
      embeddings: { v: 2 },
      format: "stream",
      overwrite: true,
    }),
    /Expected 2/,
  );
  assert.deepEqual(await readdir(dir), ["out.arrow"]);
  assert.deepEqual(await readFile(path), before);
  await writeArrow(source, path, { schema: fields, overwrite: true });
  assert.equal((await readFile(path)).subarray(0, 6).toString(), "ARROW1");
});
