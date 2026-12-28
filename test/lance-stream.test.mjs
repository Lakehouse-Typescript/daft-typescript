import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { field, schema } from "arrow-typescript";
import { fromRows, fromSource, readLance, writeLance } from "daft-typescript";

async function destination(t) {
  const root = await mkdtemp(join(tmpdir(), "daft-lance-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  return join(root, "dataset");
}
const ids = async (path) =>
  (await readLance(path, { columns: ["id"] }).collect()).map((row) => row.id);

test("publish one bounded batch before pulling the next and append to an existing dataset", async (t) => {
  const path = await destination(t);
  const frame = fromSource(async function* () {
    yield { id: "a", vec: new Float32Array([1, 0]) };
    yield { id: "b", vec: new Float32Array([0, 1]) };
    assert.deepEqual(await ids(path), ["a", "b"]);
    yield { id: "c", vec: new Float32Array([1, 1]) };
  });
  const result = await frame.writeLance(path, { batchSize: 2 });
  assert.equal(result.numRows, 3n);
  assert.equal(result.numFragments, 2);
  const next = await writeLance(fromRows([{ id: "d", vec: [0, 0] }]), path, {
    mode: "append",
    embeddings: { vec: 2 },
  });
  assert.equal(next.numRows, 4n);
  assert.deepEqual(await ids(path), ["a", "b", "c", "d"]);
  const best = await readLance(path, {
    columns: ["id"],
    nearest: { column: "vec", query: [0, 0], k: 1 },
  }).collect();
  assert.equal(best[0].id, "d");
});

test("resume keeps first writes, skips committed IDs and tolerates changed batch boundaries", async (t) => {
  const path = await destination(t);
  const options = { mode: "resume", key: "id", batchSize: 2 };
  const input = fromSource(async function* () {
    yield { id: 9007199254740993n, label: "first" };
    yield { id: 9007199254740993n, label: "duplicate" };
    yield { id: 7n, label: "partial" };
    throw new Error("source interrupted");
  });
  await assert.rejects(input.writeLance(path, options), /source interrupted/);
  assert.deepEqual(await ids(path), [9007199254740993n]);
  const rows = fromRows([
    { id: 7n, label: "second" },
    { id: 9n, label: "third" },
    { id: 9007199254740993n, label: "replayed" },
    { id: 7n, label: "ignored" },
  ]);
  const once = await rows.writeLance(path, { ...options, batchSize: 3 });
  const twice = await rows.writeLance(path, { ...options, batchSize: 1 });
  assert.equal(once.version, twice.version);
  assert.deepEqual(await readLance(path).collect(), [
    { id: 9007199254740993n, label: "first" },
    { id: 7n, label: "second" },
    { id: 9n, label: "third" },
  ]);
});

test("resume uses optimistic version checks if a concurrent append wins", async (t) => {
  const path = await destination(t);
  await fromRows([{ id: 1 }]).writeLance(path);
  const frame = fromSource(async function* () {
    await fromRows([{ id: 2 }]).writeLance(path, { mode: "append" });
    yield { id: 2 };
  });
  await assert.rejects(frame.writeLance(path, { mode: "resume", key: "id" }), {
    lanceCode: "CONFLICT",
  });
  assert.deepEqual(await ids(path), [1, 2]);
  await fromRows([{ id: 2 }, { id: 3 }]).writeLance(path, {
    mode: "resume",
    key: "id",
  });
  assert.deepEqual(await ids(path), [1, 2, 3]);
});

test("cancellation closes the input and retains the last committed prefix", async (t) => {
  const path = await destination(t);
  const controller = new AbortController();
  let closed = false;
  const frame = fromSource(async function* () {
    try {
      yield { id: "first" };
      controller.abort(new Error("cancel now"));
      yield { id: "second" };
    } finally {
      closed = true;
    }
  });
  await assert.rejects(
    frame.writeLance(path, { batchSize: 1, signal: controller.signal }),
    /cancel now/,
  );
  assert.equal(closed, true);
  assert.deepEqual(await ids(path), ["first"]);
});

test("explicit schemas support empty datasets, nulls, and stable append types", async (t) => {
  const path = await destination(t);
  const fields = schema([field("id", "int32"), field("note", "utf8")]);
  const empty = fromRows([], ["id", "note"]);
  const dataset = await empty.writeLance(path, { schema: fields });
  assert.equal(dataset.numRows, 0n);
  const frame = fromRows([
    { id: 1, note: null },
    { id: 2, note: "ok" },
  ]);
  const options = { mode: "resume", key: "id", schema: fields, batchSize: 1 };
  const after = await frame.writeLance(path, options);
  assert.equal((await empty.writeLance(path, options)).version, after.version);
  assert.deepEqual(await readLance(path).collect(), await frame.collect());
  await assert.rejects(
    frame.writeLance(path, { mode: "append", batchSize: 0 }),
    /batchSize/,
  );
  await assert.rejects(
    frame.writeLance(path, { mode: "resume" }),
    /key column/,
  );
  await assert.rejects(
    frame.writeLance(path, { mode: "resume", key: "missing" }),
    /Unknown column/,
  );
  await assert.rejects(
    fromRows([{ id: null }]).writeLance(path, options),
    /resume keys/,
  );
  await assert.rejects(frame.writeLance(path, { mode: "append" }), /schema/i);
  await assert.rejects(frame.writeLance(path), /already has a version/);
  assert.deepEqual(await ids(path), [1, 2]);
});
