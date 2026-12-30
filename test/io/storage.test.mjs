import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile, readFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { createServer } from "node:http";
import { once } from "node:events";
import { pathToFileURL } from "node:url";
import { schema, field } from "arrow-typescript";
import {
  FileRef,
  readFiles,
  readText,
  fromGlobPath,
  readBlobFiles,
  readCsv,
  readJson,
  readParquet,
  readArrow,
  writeArrow,
  fromArrow,
  readLance,
  fromColumns,
  fromRows,
  fromSource,
  col,
  range,
  download,
  embeddingValue,
} from "daft-typescript";
async function folder(t) {
  const dir = await mkdtemp(join(tmpdir(), "daft-test-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return (name) => join(dir, name);
}
test("CSV quotes and Unicode survive multiline writes, projections and globs", async (t) => {
  const path = await folder(t);
  const frame = fromRows([
    { id: 1, text: 'a,"b"\nc', ok: true },
    { id: 2, text: "東京", ok: false },
    { id: 3, text: null, ok: null },
  ]);
  await frame.writeCsv(path("a.csv"));
  assert.deepEqual(
    await readCsv(path("a.csv")).collect({ batchSize: 1 }),
    await frame.collect(),
  );
  await frame.writeCsv(path("b.csv"));
  assert.deepEqual(await readCsv(path("*.csv")).select("id").toColumns(), {
    id: [1, 2, 3, 1, 2, 3],
  });
  await writeFile(path("mixed"), "001;false\nNaN;999999999999999999999\n");
  assert.deepEqual(
    await readCsv(path("mixed"), {
      delimiter: ";",
      header: false,
      columns: ["x", "y"],
    }).collect(),
    [
      { x: "001", y: false },
      { x: "NaN", y: "999999999999999999999" },
    ],
  );
  await writeFile(path("broken"), 'a,b\n1,"missing');
  await assert.rejects(readCsv(path("broken")).collect(), /Quote|quote/);
  await assert.rejects(readCsv(path("missing")).collect(), /ENOENT/);
  await writeFile(path("empty.csv"), "a,b\n");
  assert.deepEqual(await readCsv(path("empty.csv")).toColumns(), {
    a: [],
    b: [],
  });
});
test("JSON array, JSON Lines, empty output and malformed lines", async (t) => {
  const p = await folder(t);
  const frame = fromRows([
    { id: 1, a: [1, null, 2] },
    { id: 2, a: [] },
    { id: 3, a: null },
  ]);
  for (const format of ["array", "lines"]) {
    await frame.writeJson(p(format), { format });
    assert.deepEqual(
      await readJson(p(format), { format }).collect(),
      await frame.collect(),
    );
  }
  await frame.limit(0).writeJson(p("empty"), { format: "array" });
  assert.deepEqual(JSON.parse(await readFile(p("empty"), "utf8")), []);
  await writeFile(p("bad"), '{"a":1}\n{');
  await assert.rejects(readJson(p("bad")).collect(), /line 2/);
  await writeFile(p("optional"), '{"a":1}\n{"b":2}');
  assert.deepEqual(
    await readJson(p("optional"), { columns: ["a", "b"] }).collect(),
    [
      { a: 1, b: null },
      { a: null, b: 2 },
    ],
  );
  assert.deepEqual(await readJson(p("optional")).collect({ batchSize: 1 }), [
    { a: 1, b: null },
    { a: null, b: 2 },
  ]);
  await assert.rejects(
    readJson(p("optional"), { inferRows: 1 }).collect(),
    /Unexpected field/,
  );
});
test("existing files survive failed streaming writes and collisions", async (t) => {
  const p = await folder(t);
  await writeFile(p("out"), "existing");
  await assert.rejects(range(10).writeJson(p("out")), /EEXIST/);
  const bad = fromSource(function* () {
    for (let n = 0; n < 300; n++) {
      yield { n };
    }
    throw Error("mid-stream");
  });
  await assert.rejects(
    bad.writeCsv(p("out"), { overwrite: true }),
    /mid-stream/,
  );
  assert.equal(await readFile(p("out"), "utf8"), "existing");
  assert.deepEqual(await readdir(p("")), ["out"]);
  await range(1).writeJson(p("out"), { overwrite: true });
  assert.equal(await readFile(p("out"), "utf8"), '{"id":0}\n');
});
test("local file references defer bytes and accept file URLs, size caps and UTF-8", async (t) => {
  const p = await folder(t);
  await writeFile(p("note.txt"), "line one\r\n🐝");
  const ref = new FileRef(pathToFileURL(p("note.txt")));
  assert.equal(ref.mimeType, "text/plain");
  assert.equal(await ref.size(), 14);
  await assert.rejects(ref.read({ maxBytes: 4 }), /maxBytes/);
  assert.deepEqual(await readText(p("*.txt")).toColumns(), {
    text: ["line one", "🐝"],
  });
  assert.deepEqual(
    await readText(p("note.txt"), { wholeFile: true }).toColumns(),
    { text: ["line one\r\n🐝"] },
  );
  assert.deepEqual(await fromGlobPath(p("*.txt")).collect(), [
    { path: p("note.txt"), size: 14, type: "file" },
  ]);
  assert.deepEqual(
    (await readBlobFiles(p("*.txt")).collect())[0].bytes,
    await ref.read(),
  );
  const frame = readFiles(p("*.txt")).select(
    col("file").document.decode().document.text(),
  );
  assert.deepEqual(await frame.collect(), [{ file: "line one\r\n🐝" }]);
  await assert.rejects(readFiles(p("*.pdf")).collect(), /No files/);
});
test("HTTP downloads enforce streamed byte limits, respect cancellation and support onError", async (t) => {
  const server = createServer((req, res) => {
    if (req.url === "/missing") {
      res.writeHead(404).end();
      return;
    }
    if (req.url === "/slow") {
      res.write("x");
      return;
    }
    res.write("hello");
    res.end("!");
  }).listen(0, "127.0.0.1");
  t.after(() => {
    server.closeAllConnections();
    server.close();
  });
  await once(server, "listening");
  const url = "http://127.0.0.1:" + server.address().port;
  const df = fromColumns({ url: [url, url + "/missing", null] });
  const rows = await df
    .select(download("url", { onError: "null" }).cast("string"))
    .collect();
  assert.deepEqual(rows, [{ url: "hello!" }, { url: null }, { url: null }]);
  await assert.rejects(new FileRef(url).read({ maxBytes: 5 }), /maxBytes/);
  await assert.rejects(new FileRef(url + "/slow").read({ timeoutMs: 50 }), {
    name: "TimeoutError",
  });
  const signal = AbortSignal.timeout(80);
  await assert.rejects(
    fromRows([{ url: url + "/slow" }])
      .select(download("url", { onError: "null" }))
      .collect({ signal }),
    { name: "TimeoutError" },
  );
});
test("Parquet range scan, projection, nested data, explicit schemas and filter", async (t) => {
  const p = await folder(t);
  const frame = fromRows([
    { n: 1, k: "a", nested: { scores: [1, 2] } },
    { n: 2, k: null, nested: { scores: [] } },
    { n: 3, k: "c", nested: null },
  ]);
  await frame.writeParquet(p("a.pq"), { compression: "snappy" });
  const read = readParquet(p("a.pq"));
  assert.deepEqual(await read.collect(), await frame.collect());
  assert.deepEqual(
    await read
      .withColumn("double", col("n").mul(2))
      .select("double", "k")
      .toColumns(),
    { double: [2, 4, 6], k: ["a", null, "c"] },
  );
  await assert.rejects(read.select("bad").collect(), /Unknown/);
  const filtered = readParquet(p("a.pq"), {
    filter: { column: "n", op: "gt", value: 1 },
  });
  assert.deepEqual(await filtered.select("k").toColumns(), { k: [null, "c"] });
  const explicit = [{ name: "id", type: "int" }];
  await range(1000).writeParquet(p("b.pq"), {
    schema: explicit,
    batchRows: 35,
  });
  assert.deepEqual(await readParquet(p("b.pq"), { limit: 2 }).collect(), [
    { id: 0 },
    { id: 1 },
  ]);
  await range(0).writeParquet(p("empty.pq"), { schema: explicit });
  assert.deepEqual(await readParquet(p("empty.pq")).toColumns(), { id: [] });
});
test("Arrow and Lance preserve vectors, nested columns and nearest neighbors", async (t) => {
  const p = await folder(t);
  const frame = fromColumns({
    id: ["red", "blue", "rose"],
    vec: [
      [1, 0],
      [0, 1],
      [0.75, 0.25],
    ].map((v) => embeddingValue(v)),
  });
  const table = await frame.toArrow();
  assert.equal(table.schema.fields[1].type.kind, "fixedSizeList");
  const rows = await fromArrow(table).collect();
  await writeArrow(frame, p("vectors.arrow"));
  assert.deepEqual(await readArrow(p("vectors.arrow")).collect(), rows);
  await frame.writeLance(p("dataset"));
  assert.deepEqual(await readLance(p("dataset")).collect(), rows);
  const best = await readLance(p("dataset"), {
    columns: ["id"],
    nearest: { column: "vec", query: [1, 0], k: 2, metric: "l2" },
  }).collect();
  assert.deepEqual(
    best.map((r) => r.id),
    ["red", "rose"],
  );
  assert.equal(best[0]._distance, 0);
  await assert.rejects(frame.toArrow({ embeddings: { vec: 3 } }), /Expected 3/);
  const empty = await fromColumns({ x: [] }).toArrow({
    schema: schema([field("x", "int32")]),
  });
  assert.equal(empty.schema.fields[0].type, "int32");
});
test("UTC dates retain milliseconds through Arrow and Parquet, including pre-epoch values", async (t) => {
  const p = await folder(t);
  const dates = [new Date("2024-02-29T01:02:03.456Z"), new Date(-1), null];
  const frame = fromColumns({ time: dates });
  await frame.writeParquet(p("dates.pq"));
  assert.deepEqual(
    await readParquet(p("dates.pq"), { timestamps: "date" }).toColumns(),
    { time: dates },
  );
  assert.deepEqual(await readParquet(p("dates.pq")).toColumns(), {
    time: dates.map((x) => (x ? BigInt(x.getTime()) * 1000n : null)),
  });
  const table = await frame.toArrow();
  assert.equal(table.schema.fields[0].type.unit, "ms");
  assert.deepEqual(await fromArrow(table).toColumns(), {
    time: dates.map((x) => (x ? BigInt(x.getTime()) : null)),
  });
});
