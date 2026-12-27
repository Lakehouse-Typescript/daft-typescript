import type { RayRuntime } from "ray-typescript";
import { rayBatches, readLance, type Row } from "daft-typescript";
export function remote(ray: RayRuntime) {
  const task = ray.task<(rows: Row[]) => Row[]>("worker", "work");
  return readLance("data").mapBatches(rayBatches(ray, task));
}
