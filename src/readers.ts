import { createReadStream } from "node:fs";
import { stat } from "node:fs/promises";
import { createInterface } from "node:readline";
import { Readable } from "node:stream";
import { parse } from "csv-parse";
import { Batch, col } from "./expr.js";
import { DataFrame, fromSource } from "./frame.js";
import { batches } from "./plan.js";
import { FileRef, paths, type Paths, type DownloadOptions } from "./files.js";
import {
  integer,
  namesOf,
  requireColumns,
  unique,
  type Context,
  type Row,
} from "./core.js";
import { jsonParser, type JsonNumberOptions } from "./json.js";

export function fromGlobPath(path: Paths) {
  return fromSource(
    async function* () {
      for await (const name of paths(path)) {
        const file = new FileRef(name);
        if (file.remote) {
          yield { path: name, size: await file.size(), type: "file" };
        } else {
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
      for await (const name of paths(path)) {
        yield { path: name, file: new FileRef(name) };
      }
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
          })) {
            yield { ...info, text };
          }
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
  if ((options.nullValues ?? [""]).includes(s)) {
    return null;
  }
  if (options.inferTypes === false) {
    return s;
  }
  if (s === "true" || s === "false") {
    return s === "true";
  }
  if (/^-?(0|[1-9]\d*)(\.\d+)?([eE][+-]?\d+)?$/.test(s)) {
    const v = Number(s);
    if (
      Number.isFinite(v) &&
      (!Number.isInteger(v) || Number.isSafeInteger(v))
    ) {
      return v;
    }
  }
  return s;
}
// csv-parse otherwise replaces malformed bytes with U+FFFD, merging distinct
// keys. Decode across chunk boundaries and consume a BOM only at file start.
async function* csvText(input: Readable, name: string) {
  let decoder: TextDecoder | undefined;
  let prefix: Uint8Array | undefined;
  function decode(bytes?: Uint8Array) {
    try {
      return decoder!.decode(bytes, { stream: bytes !== undefined });
    } catch (cause) {
      const encoding = decoder!.encoding.toUpperCase();
      throw new SyntaxError(`Invalid ${encoding} in ${name}`, { cause });
    }
  }
  for await (let bytes of input as AsyncIterable<Uint8Array>) {
    if (!bytes.length) {
      continue;
    }
    if (!decoder) {
      if (prefix) {
        bytes = Buffer.concat([prefix, bytes]);
      }
      if (bytes.length === 1 && bytes[0] === 0xff) {
        prefix = bytes;
        continue;
      }
      const utf16 = bytes[0] === 0xff && bytes[1] === 0xfe;
      decoder = new TextDecoder(utf16 ? "utf-16le" : "utf-8", { fatal: true });
    }
    const text = decode(bytes);
    if (text) {
      yield text;
    }
  }
  if (!decoder && prefix) {
    throw new SyntaxError(`Invalid UTF-8 in ${name}`);
  }
  if (decoder) {
    decode();
  }
}

function csvColumns(record: string[], options: CsvOptions, names?: string[]) {
  if (options.header === false) {
    return names ?? record.map((_, i) => "column_" + (i + 1));
  }
  if (!names) {
    return unique(record);
  }
  if (
    record.length !== names.length ||
    (!options.columns && record.some((n, i) => n !== names[i]))
  ) {
    throw new Error("CSV headers differ");
  }
  return names;
}

async function* csvRecords(name: string, options: CsvOptions, ctx: Context) {
  const input = source(name, ctx.signal);
  const text = Readable.from(csvText(input, name));
  const parser = parse({
    delimiter: options.delimiter ?? ",",
    skip_empty_lines: true,
  });
  text.on("error", (err) => parser.destroy(err)).pipe(parser);
  try {
    yield* parser as AsyncIterable<string[]>;
  } finally {
    parser.destroy();
    text.destroy();
    input.destroy();
  }
}

export function readCsv(path: Paths, options: CsvOptions = {}) {
  return new DataFrame({
    label: "CSV scan",
    parents: [],
    async *run(ctx, remaining = Infinity) {
      let names = options.columns && unique(options.columns);
      let selected = ctx.projection ?? names;
      let sent = false;
      for await (const name of paths(path)) {
        let indices: number[] | undefined;
        let buffer: Row[] = [];
        for await (const record of csvRecords(name, options, ctx)) {
          if (!indices) {
            names = csvColumns(record, options, names);
            selected ??= names;
            requireColumns(names, selected);
            const positions = new Map(names.map((n, i) => [n, i]));
            indices = selected.map((n) => positions.get(n)!);
            if (ctx.schemaOnly) {
              yield new Batch(selected, [], ctx);
              return;
            }
            if (options.header !== false) {
              continue;
            }
          }
          if (record.length !== names!.length) {
            throw new Error("CSV field count differs from schema");
          }
          buffer.push(
            Object.fromEntries(
              indices.map((i) => [names![i], parseValue(record[i], options)]),
            ),
          );
          remaining--;
          if (buffer.length === ctx.batchSize || remaining === 0) {
            yield new Batch(selected!, buffer, ctx);
            if (!remaining) {
              return;
            }
            sent = true;
            buffer = [];
          }
        }
        if (buffer.length) {
          yield new Batch(selected!, buffer, ctx);
          sent = true;
        }
      }
      if (!sent) {
        requireColumns(names ?? [], selected ?? []);
        yield new Batch(selected ?? [], [], ctx);
      }
    },
  });
}
export interface JsonOptions extends JsonNumberOptions {
  format?: "lines" | "array";
  columns?: string[];
  inferRows?: number;
}
// Frame bytes before decoding so an invalid sequence cannot become a replacement
// character in a key. Keep only the unfinished line across input chunks.
async function* jsonLines(input: Readable) {
  let pieces: Uint8Array[] = [];
  let afterCR = false;
  for await (const chunk of input as AsyncIterable<Uint8Array>) {
    let start = 0;
    for (let i = 0; i < chunk.length; i++) {
      const byte = chunk[i];
      if (afterCR) {
        afterCR = false;
        if (byte === 10) {
          start = i + 1;
          continue;
        }
      }
      if (byte !== 10 && byte !== 13) {
        continue;
      }
      const tail = chunk.subarray(start, i);
      yield pieces.length ? Buffer.concat([...pieces, tail]) : tail;
      pieces = [];
      afterCR = byte === 13;
      start = i + 1;
    }
    if (start < chunk.length) {
      pieces.push(chunk.subarray(start));
    }
  }
  if (pieces.length) {
    yield Buffer.concat(pieces);
  }
}

export function readJson(path: Paths, options: JsonOptions = {}) {
  const parseJson = jsonParser(options);
  if (options.format === "array") {
    return new DataFrame({
      label: "JSON array scan",
      parents: [],
      async *run(ctx) {
        const rows: Row[] = [];
        for await (const name of paths(path)) {
          const bytes = await new FileRef(name).read({ signal: ctx.signal });
          let text: string;
          try {
            text = new TextDecoder("utf-8", { fatal: true }).decode(bytes);
          } catch (cause) {
            throw new SyntaxError(`Invalid UTF-8 in ${name}`, { cause });
          }
          const data = parseJson(text);
          if (!Array.isArray(data)) {
            throw new Error("Expected a JSON array");
          }
          for (const item of data) {
            rows.push(item);
          }
        }
        yield* batches(rows, ctx, options.columns ?? namesOf(rows));
      },
    });
  }
  async function* lines(ctx: Context) {
    for await (const name of paths(path)) {
      const input = source(name, ctx.signal);
      const decoder = new TextDecoder("utf-8", {
        fatal: true,
        ignoreBOM: true,
      });
      let i = 0;
      try {
        for await (const bytes of jsonLines(input)) {
          i++;
          let line: string;
          try {
            line = decoder.decode(bytes);
          } catch (cause) {
            throw new SyntaxError(`Invalid UTF-8 in ${name} at line ${i}`, {
              cause,
            });
          }
          if (i === 1 && line.charCodeAt(0) === 0xfeff) {
            line = line.slice(1);
          }
          if (!line.trim()) {
            continue;
          }
          try {
            yield parseJson(line) as Row;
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
    names: options.columns && unique(options.columns),
    async *run(ctx, maxRows) {
      const source = lines(ctx);
      const sample: Row[] = [];
      const count = options.columns
        ? 0
        : integer(options.inferRows ?? 100, "inferRows", 1);
      try {
        for (let i = 0; i < count; i++) {
          const next = await source.next();
          if (next.done) {
            break;
          }
          sample.push(next.value);
        }
        const names = unique(options.columns ?? namesOf(sample));
        async function* rows() {
          yield* sample;
          for await (const row of source) {
            if (!options.columns) {
              for (const name of namesOf([row])) {
                if (!names.includes(name)) {
                  throw new Error(
                    `Unexpected field "${name}". Increase inferRows or supply columns.`,
                  );
                }
              }
            }
            yield row;
          }
        }
        const selected = ctx.projection ?? names;
        requireColumns(names, selected);
        yield* batches(rows(), ctx, selected, maxRows);
      } finally {
        await source.return(undefined);
      }
    },
  });
}
