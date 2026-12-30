import assert from "node:assert/strict";
import { fromRows, readParquet } from "daft-typescript";
import { scanParquet } from "polars-typescript";
import { startSeaweedFS } from "seaweedfs-typescript/server";

const frame = fromRows([
  {
    id: 9007199254740993n,
    city: "Zürich",
    vector: Float32Array.of(0.25, 0.75),
  },
  { id: 9007199254740994n, city: "東京", vector: Float32Array.of(1, 0) },
  { id: 9007199254740995n, city: "Oslo", vector: null },
]);
const server = await startSeaweedFS();
try {
  const { filer } = server.client;
  const path = "/search/vectors.parquet";
  const data = frame.toParquetStream({
    schema: [
      { name: "id", type: "long", required: true },
      { name: "city", type: "string" },
      { name: "vector", type: { type: "list", element: "float" } },
    ],
    compression: "snappy",
    batchSize: 1,
    batchRows: 2,
  });
  await filer.write(path, data);

  const file = await filer.openRangeFile(path);
  const rows = await readParquet(file).collect();
  const result = await scanParquet(file).collect();
  assert.deepEqual(result.toRecords(), rows);
  assert.equal(rows[0].id, 9007199254740993n);
  assert.deepEqual(rows[0].vector, [0.25, 0.75]);
  console.log(rows.length, "matching rows");
} finally {
  await server.close();
}
