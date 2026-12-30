import { stringify } from "csv-stringify/sync";
import { context, type Row, type ExecutionOptions } from "../core.js";
import type { DataFrame } from "../frame.js";
import { save, portable, type WriteOptions } from "./common.js";

export interface WriteCsvOptions extends WriteOptions, ExecutionOptions {
  delimiter?: string;
  header?: boolean;
}
export interface WriteJsonOptions extends WriteOptions, ExecutionOptions {
  format?: "array" | "lines";
}
function jsonRow(row: Row) {
  return JSON.stringify(portable(row), (_, v) => {
    if (typeof v === "bigint") {
      return String(v);
    }
    return v instanceof Uint8Array ? Buffer.from(v).toString("base64") : v;
  });
}
export async function writeJson(
  frame: DataFrame,
  path: string,
  options: WriteJsonOptions = {},
) {
  async function* chunks() {
    const array = options.format === "array";
    let first = true;
    if (array) {
      yield "[";
    }
    for await (const rows of frame.intoBatches(options)) {
      const text = rows.map(jsonRow).join(array ? "," : "\n");
      yield array ? (first ? "" : ",") + text : text + "\n";
      first = false;
    }
    if (array) {
      yield "]\n";
    }
  }
  return save(path, chunks(), options);
}
export async function writeCsv(
  frame: DataFrame,
  path: string,
  options: WriteCsvOptions = {},
) {
  async function* chunks() {
    let first = true;
    for await (const b of frame.plan.run(context(options))) {
      const records = b.rows.map((r) => b.names.map((n) => r[n]));
      if (first && options.header !== false) {
        records.unshift(b.names);
      }
      first = false;
      yield stringify(records, {
        delimiter: options.delimiter ?? ",",
        // Keep a one-field null row distinct from a blank physical line.
        quoted_empty: b.names.length === 1,
        quoted_match: /^\uFEFF/,
        cast: { boolean: (x) => String(x), date: (d) => d.toISOString() },
      });
    }
  }
  return save(path, chunks(), options);
}
