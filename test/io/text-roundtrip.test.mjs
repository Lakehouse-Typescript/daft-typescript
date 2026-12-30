import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { col, fromRows, readCsv, readJson } from "daft-typescript";

async function folder(t) {
  const dir = await mkdtemp(join(tmpdir(), "daft-text-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return (name) => join(dir, name);
}

test("one-column CSV preserves null rows with and without a header", async (t) => {
  const p = await folder(t);
  const rows = [null, 1, null, null, 2, null].map((id) => ({ id }));
  for (const header of [true, false]) {
    const file = p(String(header));
    await fromRows(rows).writeCsv(file, { header, batchSize: 1 });
    const options = header ? {} : { header, columns: ["id"] };
    assert.deepEqual(await readCsv(file, options).collect(), rows);
  }
  await fromRows([{ id: "" }, { id: "a" }]).writeCsv(p("empty-string"));
  assert.deepEqual(
    await readCsv(p("empty-string"), { nullValues: [] }).toColumns(),
    { id: ["", "a"] },
  );
  await fromRows([{ id: "\ufeffA" }, { id: "A" }]).writeCsv(p("labels"), {
    header: false,
  });
  assert.deepEqual(
    await readCsv(p("labels"), { header: false, columns: ["id"] }).toColumns(),
    { id: ["\ufeffA", "A"] },
  );
});

test("empty CSV shards keep the schema of later files", async (t) => {
  const p = await folder(t);
  await writeFile(p("empty"), "");
  await writeFile(p("blank"), "\n\n");
  await writeFile(p("data"), "id,label\n1,one\n2,two\n");
  const input = readCsv([p("empty"), p("blank"), p("data"), p("empty")]);
  assert.deepEqual(await input.columnNames(), ["id", "label"]);
  assert.deepEqual(await input.select("id").toColumns({ batchSize: 1 }), {
    id: [1, 2],
  });
  await input.writeCsv(p("copy"));
  assert.deepEqual(await readCsv(p("copy")).collect(), await input.collect());
  assert.deepEqual(await readCsv([p("blank"), p("empty")]).collect(), []);
  assert.deepEqual(await readCsv([], { columns: ["id"] }).toColumns(), {
    id: [],
  });
  await writeFile(p("mismatch"), "label,id\nthree,3\n");
  await assert.rejects(
    readCsv([p("data"), p("empty"), p("mismatch")]).collect(),
    /headers differ/,
  );
});

test("text previews stop at the requested row across shards and partial batches", async (t) => {
  const p = await folder(t);
  await writeFile(p("first"), "id,tag\n1,a\n2,b\n");
  await writeFile(p("second"), "id,tag\n3,c\n4,d\n5,e\n");
  await writeFile(p("header"), "id,tag\n");
  const missing = p("missing");
  assert.deepEqual(await readCsv([p("header"), missing]).columnNames(), [
    "id",
    "tag",
  ]);
  await writeFile(
    p("lines"),
    [1, 2, 3, 4, 5].map((id) => JSON.stringify({ id })).join("\n") +
      "\ninvalid\n",
  );
  for (const frame of [
    readCsv([p("first"), p("second"), missing]),
    readJson(p("lines"), { columns: ["id"] }),
    readJson(p("lines"), { inferRows: 2 }),
  ]) {
    assert.deepEqual(
      await frame.select("id").limit(5).toColumns({ batchSize: 3 }),
      {
        id: [1, 2, 3, 4, 5],
      },
    );
    await assert.rejects(frame.collect(), /ENOENT|Invalid JSON/);
  }
});

test("invalid CSV bytes cannot merge keys or replace a complete output", async (t) => {
  const p = await folder(t);
  await writeFile(p("out"), "complete");
  for (const bad of [
    Buffer.from([0x80]),
    Buffer.from([0xc2]),
    Buffer.from([0xf0, 0x80, 0x80, 0x80]),
  ]) {
    await writeFile(
      p("bad"),
      Buffer.concat([Buffer.from("id\n" + "valid\n".repeat(12000)), bad]),
    );
    await assert.rejects(
      readCsv(p("bad")).writeJson(p("out"), {
        overwrite: true,
        batchSize: 500,
      }),
      /Invalid UTF-8.*bad/,
    );
    assert.equal(await readFile(p("out"), "utf8"), "complete");
  }
  assert.deepEqual((await readdir(p("."))).sort(), ["bad", "out"]);
});

test("CSV decodes multibyte values split over file chunks, BOMs and quoted multiline fields", async (t) => {
  const p = await folder(t);
  const start = '\ufeff"id",label\r\n1,"';
  const label = "x".repeat(65535 - Buffer.byteLength(start)) + "🌳\n\ufefftree";
  const csv = start + label + '"\r\n2,�\r\n';
  for (const encoding of ["utf8", "utf16le"]) {
    await writeFile(p(encoding), csv, encoding);
    const data = readCsv(p(encoding));
    assert.deepEqual(await data.toColumns({ batchSize: 1 }), {
      id: [1, 2],
      label: [label, "�"],
    });
    assert.deepEqual(await data.limit(1).collect({ batchSize: 1 }), [
      { id: 1, label },
    ]);
  }
});

test("JSON Lines and arrays encode Buffer slices and Uint8Array values as the same base64", async (t) => {
  const p = await folder(t);
  const bytes = Buffer.from([9, 1, 2, 3, 9]).subarray(1, 4);
  const row = {
    a: bytes,
    b: new Uint8Array(bytes),
    c: [bytes, { nested: Buffer.alloc(0) }],
    d: { type: "Buffer", data: [1, 2] },
  };
  for (const format of ["lines", "array"]) {
    await fromRows([row]).writeJson(p(format), { format });
    assert.deepEqual(await readJson(p(format), { format }).collect(), [
      { a: "AQID", b: "AQID", c: ["AQID", { nested: "" }], d: row.d },
    ]);
  }
});

test("binary casts retain leading U+FEFF in a text field", async () => {
  const text = ["\ufeffA", "A", "\ufeff", "", null];
  const frame = fromRows(text.map((id) => ({ id })));
  const encoded = col("id").cast("binary");
  for (const type of ["utf8", "string"]) {
    assert.deepEqual(await frame.select(encoded.cast(type)).toColumns(), {
      id: text,
    });
  }
});
