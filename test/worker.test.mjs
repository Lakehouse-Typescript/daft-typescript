import { init } from "ray-typescript";
import { range, rayBatches } from "daft-typescript";
import assert from "node:assert/strict";
import test from "node:test";
test(
  "Ray executes bounded remote batches and preserves order",
  { timeout: 15000 },
  async () => {
    const ray = await init({
      numCpus: 2,
      modules: { ops: new URL("./workers.mjs", import.meta.url) },
    });
    try {
      const fn = rayBatches(ray, ray.task("ops", "squareBatch"));
      const rows = await range(7)
        .mapBatches(fn, { batchSize: 2, concurrency: 3 })
        .collect();
      assert.deepEqual(
        rows,
        Array.from({ length: 7 }, (_, id) => ({
          id,
          squared: id ** 2,
          inWorker: true,
        })),
      );
    } finally {
      await ray.close();
    }
  },
);
