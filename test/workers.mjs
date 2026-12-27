import { isMainThread } from "node:worker_threads";
export function squareBatch(rows) {
  return rows.map(({ id }) => ({
    id,
    squared: id * id,
    inWorker: !isMainThread,
  }));
}
