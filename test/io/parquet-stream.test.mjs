import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { readParquetLayout, readParquetMetadata } from "parquet-typescript";
import { tensor } from "pytorch-typescript";
import {
  fromQueryStream,
  fromRows,
  fromSource,
  readParquet,
  toParquetStream,
} from "daft-typescript";

const ids = [{ name: "id", type: "long", required: true }];
const body = async (chunks) => Buffer.concat(await Array.fromAsync(chunks));

test("row groups and the footer form a single file across execution batches", async () => {
  const schema = [
    ...ids,
    { name: "place", type: "string" },
    { name: "at", type: "timestamptz_ns" },
  ];
  const rows = [
    { id: 9007199254740993n, place: "Zürich", at: new Date(-1) },
    { id: -9223372036854775808n, place: null, at: 5n },
    { id: 9223372036854775807n, place: "東京", at: null },
  ];
  for (const compression of ["uncompressed", "snappy", "zstd"]) {
    const chunks = await Array.fromAsync(
      toParquetStream(fromRows(rows), {
        schema,
        batchSize: 1,
        batchRows: 2,
        compression,
      }),
    );
    assert.ok(chunks.length >= 3);
    assert.ok(chunks.every((x) => x instanceof Uint8Array));
    const bytes = Buffer.concat(chunks);
    const meta = await readParquetMetadata(bytes);
    assert.deepEqual(
      meta.rowGroups.map((g) => g.rowCount),
      [2n, 1n],
    );
    assert.deepEqual(await readParquet(bytes).collect(), [
      { ...rows[0], at: -1000000n },
      rows[1],
      rows[2],
    ]);
  }
});

test("declared fields survive an empty stream", async () => {
  const bytes = await body(fromRows([]).toParquetStream({ schema: ids }));
  const { tree } = await readParquetLayout(bytes);
  assert.equal(tree.children[0].element.type, "INT64");
  assert.equal(tree.children[0].element.repetition_type, "REQUIRED");
  assert.deepEqual(await readParquet(bytes).toColumns(), { id: [] });
});

test("the file and stream writers agree on typed lists, tensors and sliced binary", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "daft-parquet-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const file = join(dir, "vectors.parquet");
  const vector = { type: "list", element: "float" };
  const schema = [
    { name: "embedding", type: vector },
    { name: "bytes", type: "binary" },
    {
      name: "features",
      type: {
        type: "struct",
        fields: [{ name: "pixels", type: { type: "list", element: "int" } }],
      },
    },
    { name: "vectors", type: { type: "list", element: vector } },
    { name: "labels", type: { type: "map", key: "string", value: vector } },
  ];
  const bytes = Buffer.from([8, 1, 2, 9]).subarray(1, 3);
  const embedding = Float32Array.of(0, 0.5);
  const features = Object.freeze({ pixels: bytes });
  const vectors = [tensor([0.25, 0.5]), null];
  const pairs = [["a", embedding]];
  const frame = fromRows(
    [new Map(pairs), pairs].map((labels) => ({
      embedding,
      bytes,
      features,
      vectors,
      labels,
    })),
  );
  const opts = { schema, batchSize: 1, batchRows: 1 };
  const streamed = await body(frame.toParquetStream(opts));
  await frame.writeParquet(file, opts);
  assert.deepEqual(await readFile(file), streamed);
  const expected = {
    embedding: [0, 0.5],
    bytes: Uint8Array.of(1, 2),
    features: { pixels: [1, 2] },
    vectors: [[0.25, 0.5], null],
    labels: new Map([["a", [0, 0.5]]]),
  };
  assert.deepEqual(await readParquet(streamed).collect(), [expected, expected]);
  assert.equal(features.pixels, bytes);
  assert.equal(pairs[0][1], embedding);
});

function cursor() {
  const state = { opens: 0, pulls: 0, closes: 0 };
  const frame = fromQueryStream(async () => {
    state.opens++;
    return {
      columns: ["id"],
      rows: (async function* () {
        try {
          for (;;) {
            yield { id: BigInt(++state.pulls) };
          }
        } finally {
          state.closes++;
        }
      })(),
    };
  });
  return { state, frame };
}

test("a slow consumer controls each pull and an early return closes the cursor", async () => {
  const { state, frame } = cursor();
  const output = frame.toParquetStream({
    schema: ids,
    batchSize: 2,
    batchRows: 4,
  });
  assert.equal(state.opens, 0);
  assert.ok((await output.next()).value.length);
  assert.deepEqual(state, { opens: 1, pulls: 4, closes: 0 });
  assert.ok((await output.next()).value.length);
  assert.equal(state.pulls, 8);
  await output.return();
  assert.deepEqual(state, { opens: 1, pulls: 8, closes: 1 });
});

test("cancelling a paused upload releases the source before another pull", async () => {
  const { state, frame } = cursor();
  const controller = new AbortController();
  const options = {
    schema: ids,
    batchSize: 2,
    batchRows: 2,
    signal: controller.signal,
  };
  const output = frame.toParquetStream(options);
  await output.next();
  const reason = new Error("upload stopped");
  controller.abort(reason);
  await assert.rejects(output.next(), (err) => err === reason);
  await assert.rejects(
    frame.toParquetStream(options).next(),
    (err) => err === reason,
  );
  assert.deepEqual(state, { opens: 1, pulls: 2, closes: 1 });
});

test("cancelling a final short group omits the footer", async () => {
  const controller = new AbortController();
  const stream = fromRows([{ id: 1n }]).toParquetStream({
    schema: ids,
    signal: controller.signal,
  });
  assert.ok((await stream.next()).value.length);
  controller.abort();
  await assert.rejects(stream.next(), { name: "AbortError" });
});

test("invalid options fail before opening a cursor", async () => {
  const { state, frame } = cursor();
  await assert.rejects(frame.toParquetStream().next(), /schema/);
  await assert.rejects(
    frame.toParquetStream({ schema: ids, batchRows: 0 }).next(),
    /batchRows/,
  );
  await assert.rejects(
    frame.toParquetStream({ schema: ids, batchSize: 0 }).next(),
    /batchSize/,
  );
  assert.equal(state.opens, 0);
});

test("a late encoding failure closes the source and leaves the destination alone", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "daft-parquet-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const path = join(dir, "valid.parquet");
  const options = { schema: ids, batchRows: 1, batchSize: 1 };
  await fromRows([{ id: 100n }]).writeParquet(path, options);
  let closed = 0;
  const frame = fromSource(async function* () {
    try {
      yield { id: 1n };
      yield { id: 1n << 63n };
      assert.fail("another row requested");
    } finally {
      closed++;
    }
  });
  const output = frame.toParquetStream(options);
  assert.ok((await output.next()).value.length);
  await assert.rejects(output.next(), /64-bit|long/);
  await assert.rejects(
    frame.writeParquet(path, { ...options, overwrite: true }),
    /64-bit|long/,
  );
  assert.equal(closed, 2);
  assert.deepEqual(await readdir(dir), ["valid.parquet"]);
  assert.deepEqual(await readParquet(path).collect(), [{ id: 100n }]);
});
