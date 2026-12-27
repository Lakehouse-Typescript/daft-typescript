import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { parse } from "csv-parse";
import { Batch, col } from "./expr.js";
import { DataFrame, fromSource } from "./frame.js";
import { batches } from "./plan.js";
import { FileRef, paths, type Paths, type DownloadOptions } from "./files.js";
import { integer, namesOf, unique, type Context, type Row } from "./core.js";

export function fromGlobPath(path: Paths) {
  return fromSource(
    async function* () {
      for await (const name of paths(path)) {
        const file = new FileRef(name);
        if (file.remote)
          yield { path: name, size: await file.size(), type: "file" };
        else {
          const info = await stat(name);
          yield {
            path: name,
            size: info.size,
            type: info.isDirectory() ? "directory" : "file",
          };
        }
      }
    },
    ["path", "size", "type"],
    "Glob",
  );
}
export function readFiles(path: Paths) {
  return fromSource(
    async function* () {
      for await (const name of paths(path))
        yield { path: name, file: new FileRef(name) };
    },
    ["path", "file"],
    "Files",
  );
}
export function readBlobFiles(path: Paths, options: DownloadOptions = {}) {
  return readFiles(path)
    .withColumn("bytes", col("file").url.download(options))
    .exclude("file");
}
function source(path: string, signal?: AbortSignal) {
  const file = new FileRef(path);
  return file.remote
    ? Readable.from(
        (async function* () {
          yield await file.read({ signal });
        })(),
      )
    : createReadStream(path, { signal });
}
export function readText(
  path: Paths,
  options: { wholeFile?: boolean; includePath?: boolean } = {},
) {
  return fromSource(
    async function* (ctx) {
      for await (const name of paths(path)) {
        const info = options.includePath ? { path: name } : {};
        if (options.wholeFile) {
          yield {
            ...info,
            text: new TextDecoder().decode(
              await new FileRef(name).read({ signal: ctx.signal }),
            ),
          };
          continue;
        }
        const stream = source(name, ctx.signal);
        try {
          for await (const text of createInterface({
            input: stream,
            crlfDelay: Infinity,
          }))
            yield { ...info, text };
        } finally {
          stream.destroy();
        }
      }
    },
    options.includePath ? ["path", "text"] : ["text"],
    "Text scan",
  );
}
export interface CsvOptions {
  delimiter?: string;
  header?: boolean;
  columns?: string[];
  inferTypes?: boolean;
  nullValues?: string[];
}
function parseValue(s: string, options: CsvOptions): unknown {
  if ((options.nullValues ?? [""]).includes(s)) return null;
  if (options.inferTypes === false) return s;
  if (s === "true" || s === "false") return s === "true";
  if (/^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$/.test(s)) {
    const v = Number(s);
    if (Number.isFinite(v) && (!Number.isInteger(v) || Number.isSafeInteger(v)))
      return v;
  }
  return s;
}
export function readCsv(path: Paths, options: CsvOptions = {}) {
  return new DataFrame({
    label: "CSV scan",
    parents: [],
    async *run(ctx) {
      let names = options.columns && unique(options.columns);
      for await (const name of paths(path)) {
        const input = source(name, ctx.signal);
        const parser = parse({
          delimiter: options.delimiter ?? ",",
          bom: true,
          skip_empty_lines: true,
        });
        input.on("error", (err) => parser.destroy(err)).pipe(parser);
        let first = true,
          buffer: Row[] = [],
          sent = false;
        try {
          for await (const record of parser as AsyncIterable<string[]>) {
            if (first) {
              first = false;
              if (options.header !== false) {
                names ??= unique(record);
                if (
                  record.length !== names.length ||
                  (!options.columns && record.some((n, i) => n !== names![i]))
                )
                  throw new Error("CSV headers differ");
                continue;
              }
              names ??= record.map((_, i) => "column_" + (i + 1));
            }
            if (record.length !== names!.length)
              throw new Error("CSV field count differs from schema");
            buffer.push(
              Object.fromEntries(
                names!.map((n, i) => [n, parseValue(record[i], options)]),
              ),
            );
            if (buffer.length === ctx.batchSize) {
              yield new Batch(names!, buffer, ctx);
              sent = true;
              buffer = [];
            }
          }
          if (buffer.length || !sent) yield new Batch(names ?? [], buffer, ctx);
        } finally {
          parser.destroy();
          input.destroy();
        }
      }
    },
  });
}
export interface JsonOptions {
  format?: "lines" | "array";
  columns?: string[];
  inferRows?: number;
}
export function readJson(path: Paths, options: JsonOptions = {}) {
  if (options.format === "array")
    return new DataFrame({
      label: "JSON array scan",
      parents: [],
      async *run(ctx) {
        const rows: Row[] = [];
        for await (const name of paths(path)) {
          const data = JSON.parse(
            new TextDecoder().decode(
              await new FileRef(name).read({ signal: ctx.signal }),
            ),
          );
          if (!Array.isArray(data)) throw new Error("Expected a JSON array");
          for (const item of data) rows.push(item);
        }
        yield* batches(rows, ctx, options.columns ?? namesOf(rows));
      },
    });
  async function* lines(ctx: Context) {
    for await (const name of paths(path)) {
      const input = source(name, ctx.signal);
      let i = 0;
      try {
        for await (const line of createInterface({
          input,
          crlfDelay: Infinity,
        })) {
          i++;
          if (!line.trim()) continue;
          try {
            yield JSON.parse(line) as Row;
          } catch (error) {
            throw new SyntaxError(`Invalid JSON in ${name} at line ${i}`, {
              cause: error,
            });
          }
        }
      } finally {
        input.destroy();
      }
    }
  }
  return new DataFrame({
    label: "JSON lines scan",
    parents: [],
    names: options.columns,
    async *run(ctx) {
      const source = lines(ctx);
      const sample: Row[] = [];
      const count = options.columns
        ? 0
        : integer(options.inferRows ?? 100, "inferRows", 1);
      try {
        for (let i = 0; i < count; i++) {
          const next = await source.next();
          if (next.done) break;
          sample.push(next.value);
        }
        const names = unique(options.columns ?? namesOf(sample));
        async function* rows() {
          yield* sample;
          for await (const row of source) {
            if (!options.columns)
              for (const name of namesOf([row])) {
                if (!names.includes(name))
                  throw new Error(
                    `Unexpected field "${name}". Increase inferRows or supply columns.`,
                  );
              }
            yield row;
          }
        }
        yield* batches(rows(), ctx, names);
      } finally {
        await source.return(undefined);
      }
    },
  });
}
