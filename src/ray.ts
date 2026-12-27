import type { Row } from "./core.js";
import type { BatchMapper } from "./frame.js";

/** Adapt a registered Ray task. The caller owns the runtime and worker module. */
export function rayBatches<Ref>(
  runtime: {
    get(ref: NoInfer<Ref>): Promise<Row[]>;
    cancel(ref: NoInfer<Ref>): Promise<void>;
  },
  task: { remote(rows: Row[]): Ref },
): BatchMapper {
  return async (rows, signal) => {
    signal?.throwIfAborted();
    const ref = task.remote(rows);
    const cancel = () => {
      void runtime.cancel(ref).catch(() => {});
    };
    signal?.addEventListener("abort", cancel, { once: true });
    try {
      const result = await runtime.get(ref);
      signal?.throwIfAborted();
      return result;
    } finally {
      signal?.removeEventListener("abort", cancel);
    }
  };
}
