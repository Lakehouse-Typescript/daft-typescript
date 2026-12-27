import assert from "node:assert/strict";
import { Operator } from "opendal-typescript";
import { writeParquet } from "parquet-typescript";
import { readParquet } from "daft-typescript";

const store = new Operator("memory");
try {
  const schema = [
    { name: "id", type: "long" },
    { name: "time", type: "timestamptz" },
    { name: "amount", type: "int" },
  ];
  const first = 9007199254740993n;
  for (let part = 0; part < 3; part++) {
    const rows = [0, 1].map((offset) => {
      const index = part * 2 + offset;
      return {
        id: first + BigInt(index),
        time: BigInt(index * 1000 - 1),
        amount: 10 + index,
      };
    });
    await store.write(
      `orders/part-${part}.parquet`,
      writeParquet(schema, rows),
    );
  }

  const opened = [];
  async function* partitions(options) {
    const files = await store.lister("orders/", {
      ...options,
      glob: "*.parquet",
    });
    try {
      for await (const entry of files) {
        opened.push(entry.name());
        yield await store.openRangeSource(entry.path(), options);
      }
    } finally {
      await files.close();
    }
  }

  const orders = readParquet(partitions, { timestamps: "date" });
  const preview = await orders.select("id", "time").limit(3).collect();
  assert.deepEqual(opened, ["part-0.parquet", "part-1.parquet"]);
  assert.deepEqual(
    preview.map(({ id }) => id),
    [first, first + 1n, first + 2n],
  );
  assert.deepEqual(
    preview.map(({ time }) => time.getTime()),
    [-1, 0, 1],
  );
  console.log("Preview", preview.length, "rows from", opened.length, "files");

  opened.length = 0;
  const { amount } = await orders.select("amount").toColumns();
  const total = amount.reduce((sum, value) => sum + value, 0);
  assert.equal(total, 75);
  assert.equal(opened.length, 3);
  console.log("Total", total, "from", opened.length, "files");
} finally {
  await store.close();
}
