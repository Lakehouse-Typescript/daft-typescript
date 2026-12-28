import test from "node:test";
import assert from "node:assert/strict";
import { mkdtemp, rm, writeFile, readFile } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { readJson, col, fromRows, sql } from "daft-typescript";

async function folder(t) {
  const dir = await mkdtemp(join(tmpdir(), "daft-ids-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  return (name) => join(dir, name);
}

const first = 9007199254740992n;
const second = first + 1n;
const lines = [
  `{"id":${first},"qty":3}`,
  `{"id":${second},"qty":4}`,
  `{"id":${first},"qty":2}`,
  `{"id":"${first}","qty":1}`,
];

for (const format of ["lines", "array"]) {
  test(`${format} preserves adjacent keys through grouping and SQL joins`, async (t) => {
    const path = await folder(t);
    const text =
      format === "array" ? "[" + lines.join(",") + "]" : lines.join("\r\n");
    await writeFile(path("in"), "\ufeff" + text);
    const orders = readJson(path("in"), { format, inferRows: 1 });
    assert.deepEqual(
      await orders
        .groupBy("id")
        .agg(col("qty").sum().alias("qty"))
        .collect({ batchSize: 1 }),
      [
        { id: first, qty: 5 },
        { id: second, qty: 4 },
        { id: String(first), qty: 1 },
      ],
    );
    const wanted = fromRows([{ id: second }]);
    assert.deepEqual(
      await sql("SELECT qty FROM orders JOIN wanted USING (id)", {
        orders,
        wanted,
      }).collect(),
      [{ qty: 4 }],
    );
    await orders.writeJson(path("out"), { format, batchSize: 1 });
    assert.match(await readFile(path("out"), "utf8"), /"9007199254740993"/);
    const ids = async (largeIntegers) =>
      (
        await readJson(path("in"), {
          format,
          largeIntegers,
          columns: ["id"],
        }).toColumns()
      ).id;
    assert.deepEqual(
      await ids("string"),
      [first, second, first, first].map(String),
    );
    assert.deepEqual(await ids("number"), [
      Number(first),
      Number(second),
      Number(first),
      String(first),
    ]);
  });

  test(`${format} reports malformed UTF-8 before publishing a replacement`, async (t) => {
    const path = await folder(t);
    const input = Buffer.from(
      format === "array" ? '[{"id":1},{"id":"X"}]' : '{"id":1}\r\n\n{"id":"X"}',
    );
    input[input.indexOf("X")] = 0xff;
    await writeFile(path("bad"), input);
    await writeFile(path("out"), "complete");
    await assert.rejects(
      readJson(path("bad"), { format, columns: ["id"] }).writeJson(
        path("out"),
        { overwrite: true, batchSize: 1 },
      ),
      format === "array"
        ? /Invalid UTF-8.*bad/
        : /Invalid UTF-8.*bad at line 3/,
    );
    assert.equal(await readFile(path("out"), "utf8"), "complete");
  });
}

test("string expressions and file scans share exact nested integers", async (t) => {
  const path = (await folder(t))("nested");
  const text = String.raw`{"a":[-9223372036854775808,18446744073709551615,9007199254740991,-9007199254740991,-0,1.125,1e20,9007199254740993.0,"9007199254740993",null],"9007199254740993":"x\"9007199254740993"}`;
  await writeFile(path, text);
  const frame = fromRows([{ text }, { text: null }]);
  const decode = async (opts) =>
    (await frame.select(col("text").str.json(opts).alias("v")).toColumns()).v;
  const expected = {
    ...JSON.parse(text),
    a: [
      -9223372036854775808n,
      18446744073709551615n,
      ...JSON.parse(text).a.slice(2),
    ],
  };
  assert.deepEqual(await decode(), [expected, null]);
  assert.deepEqual(await readJson(path).collect(), [expected]);
  assert.deepEqual(await decode({ largeIntegers: "number" }), [
    JSON.parse(text),
    null,
  ]);
  assert.equal(
    (await decode({ largeIntegers: "string" }))[0].a[0],
    "-9223372036854775808",
  );
  assert.throws(
    () => readJson(path, { largeIntegers: "float" }),
    /largeIntegers/,
  );
  assert.throws(
    () => col("text").str.json({ largeIntegers: "float" }),
    /largeIntegers/,
  );
});

test("split CRLF and multibyte characters preserve JSON line boundaries", async (t) => {
  const path = (await folder(t))("split");
  const row = JSON.stringify({ id: "x".repeat(65535 - 9) });
  assert.equal(Buffer.byteLength(row), 65535);
  const label = "y".repeat(65535 - 1 - 7) + "🌲�";
  await writeFile(
    path,
    row + "\r\n" + JSON.stringify({ id: label }) + '\r{"id":9007199254740993}',
  );
  assert.deepEqual(await readJson(path).collect(), [
    JSON.parse(row),
    { id: label },
    { id: second },
  ]);
});
