import assert from "node:assert/strict";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import test from "node:test";
import { fromRows, readParquet } from "daft-typescript";
import { init } from "ray-typescript";
import { readParquet as readRay } from "ray-typescript/data";

test("Ray repartitions Daft Parquet with exact int64 IDs and nullable text", async (t) => {
  const dir = await mkdtemp(join(tmpdir(), "daft-ray-"));
  t.after(() => rm(dir, { recursive: true, force: true }));
  const ray = await init({ numCpus: 2 });
  t.after(() => ray.close());

  const rows = [
    { id: 9007199254740993n, label: "東京" },
    { id: -9007199254740993n, label: null },
    { id: 3n, label: "Lima" },
  ];
  const input = join(dir, "source.parquet");
  await fromRows(rows).writeParquet(input, {
    compression: "zstd",
    schema: [
      { name: "id", type: "long" },
      { name: "label", type: "string" },
    ],
  });
  const parts = await readRay(ray, input)
    .repartition(2)
    .writeParquet(join(dir, "parts"), { id: "INT64", label: "STRING" });
  assert.equal(parts.length, 2);
  assert.deepEqual(await readParquet(parts).collect(), rows);
});
