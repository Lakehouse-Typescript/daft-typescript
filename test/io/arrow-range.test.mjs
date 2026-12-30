import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";
import test from "node:test";
import {
  field,
  schema,
  Table,
  tableFromRows,
  tableToIPC,
} from "arrow-typescript";
import { lit, readArrow } from "daft-typescript";

const fields = schema([
  field("id", "int64"),
  field("payload", "utf8"),
  field("tag", "utf8"),
]);
const data = Array.from({ length: 6 }, (_, i) => ({
  id: 9007199254740992n + BigInt(i),
  payload: String(i).repeat(100_000),
  tag: i % 2 === 0 ? "東" : null,
}));
const table = new Table(
  fields,
  [0, 2, 4].flatMap((i) => tableFromRows(data.slice(i, i + 2), fields).batches),
);
const bytes = tableToIPC(table, "file");

function tracked(file, method = "readRange") {
  const reads = [];
  const reader = {
    size: file.length,
    async [method](offset, length, signal) {
      assert.equal(this, reader);
      assert.ok(offset >= 0 && length > 0 && offset + length <= file.length);
      reads.push({ offset, length, signal });
      return file.subarray(offset, offset + length);
    },
    close: assert.fail,
  };
  return {
    reader,
    reads,
    bytesRead: () => reads.reduce((n, r) => n + r.length, 0),
  };
}

test("Arrow range scans fetch schema, selected buffers and just enough record batches", async () => {
  const { reader, reads, bytesRead } = tracked(bytes);
  const frame = readArrow(reader);
  assert.equal(reads.length, 0);
  assert.deepEqual(await frame.columnNames(), ["id", "payload", "tag"]);
  assert.ok(bytesRead() < 4096);
  reads.length = 0;
  const signal = new AbortController().signal;
  const page = frame.select("tag", "id").limit(3);
  assert.deepEqual(
    await page.collect({ signal, batchSize: 2 }),
    data.slice(0, 3).map(({ tag, id }) => ({ tag, id })),
  );
  assert.ok(reads.every((r) => r.signal === signal));
  assert.ok(bytesRead() < 8192);
  const previewBytes = bytesRead();
  reads.length = 0;
  await frame.select("tag", "id").collect();
  assert.ok(bytesRead() > previewBytes);
  reads.length = 0;
  assert.equal(await frame.countRows({ batchSize: 1 }), 6);
  assert.ok(bytesRead() < 8192);
  reads.length = 0;
  assert.deepEqual(await frame.head(1), data.slice(0, 1));
  assert.ok(bytesRead() < bytes.length / 2);
  await assert.rejects(frame.select("missing").collect(), /column|field/i);
});

test("Arrow readAt sources handle compression, dictionaries, empty files and repeated actions", async () => {
  for (const compression of ["lz4", "zstd"]) {
    const file = tableToIPC(table, "file", {
      compression,
      dictionaryColumns: ["tag"],
    });
    const { reader } = tracked(file, "readAt");
    const frame = readArrow(reader, { maxConcurrentReads: 1 });
    assert.deepEqual(
      await Array.fromAsync(frame.intoBatches({ batchSize: 4 })),
      [data.slice(0, 4), data.slice(4)],
    );
    assert.deepEqual(await frame.select(lit(1).alias("one")).toColumns(), {
      one: [1, 1, 1, 1, 1, 1],
    });
    assert.deepEqual(await frame.select("tag").toColumns(), {
      tag: data.map((r) => r.tag),
    });
  }
  const empty = tableToIPC(new Table(fields, []), "file");
  assert.deepEqual(await readArrow(tracked(empty).reader).toColumns(), {
    id: [],
    payload: [],
    tag: [],
  });
});

test("Arrow range errors and cancellation preserve the caller's reason and close no borrowed reader", async () => {
  const { reader, reads } = tracked(bytes);
  await assert.rejects(readArrow({ ...reader, size: NaN }).collect(), /size/i);
  await assert.rejects(
    readArrow({ ...reader, readRange: () => bytes.subarray(0, 1) }).collect(),
    /length|bytes/i,
  );
  await assert.rejects(
    readArrow(reader, { maxConcurrentReads: 0 }).collect(),
    /maxConcurrentReads/,
  );
  await assert.rejects(
    readArrow(reader, { maxMetadataBytes: 1 }).collect(),
    /limit/i,
  );
  const controller = new AbortController();
  const reason = new Error("preview cancelled");
  const source = {
    size: bytes.length,
    readRange(_offset, _length, signal) {
      controller.abort(reason);
      assert.equal(signal.reason, reason);
      throw Error("transport closed");
    },
  };
  await assert.rejects(
    readArrow(source, { signal: controller.signal }).collect(),
    (err) => err === reason,
  );
  reads.length = 0;
  await assert.rejects(
    readArrow(reader, { signal: controller.signal }).collect(),
    (err) => err === reason,
  );
  assert.equal(reads.length, 0);
  const other = new AbortController();
  const rows = readArrow(reader).iterRows({
    batchSize: 1,
    signal: other.signal,
  });
  assert.deepEqual((await rows.next()).value, data[0]);
  const before = reads.length;
  other.abort(reason);
  await assert.rejects(rows.next(), (err) => err === reason);
  assert.equal(reads.length, before);
});

test("local paths and file URLs retain IPC stream and file support", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "daft-arrow-read-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  for (const format of ["file", "stream"]) {
    const path = join(dir, "rows " + format);
    await writeFile(path, tableToIPC(table, format));
    for (const file of [path, pathToFileURL(path).href]) {
      assert.deepEqual(
        await readArrow(file).select("id").head(3),
        data.slice(0, 3).map(({ id }) => ({ id })),
      );
      await assert.rejects(
        readArrow(file, { maxBodyBytes: 16 }).collect(),
        /limit/,
      );
    }
  }
});
