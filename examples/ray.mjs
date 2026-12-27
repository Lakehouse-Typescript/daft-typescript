import { init } from "ray-typescript";
import { fromRows, rayBatches } from "daft-typescript";
const ray = await init({
  numCpus: 2,
  modules: { docs: new URL("./worker.mjs", import.meta.url) },
});
try {
  const task = ray.task("docs", "summarize");
  const pages = fromRows([
    { id: 1, text: "Warm light" },
    { id: 2, text: "Snow at dawn" },
    { id: 3, text: "Noon" },
  ]);
  const result = pages.mapBatches(rayBatches(ray, task), {
    batchSize: 1,
    concurrency: 2,
  });
  console.log(JSON.stringify(await result.collect()));
} finally {
  await ray.close();
}
