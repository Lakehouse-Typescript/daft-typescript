import { Tensor } from "pytorch-typescript";

export type Row = Record<string, unknown>;
export type Columns = Record<string, ArrayLike<unknown>>;
export type MaybePromise<T> = T | PromiseLike<T>;
export type OnError = "raise" | "null";
export interface ExecutionOptions {
  batchSize?: number;
  concurrency?: number;
  signal?: AbortSignal;
}
export interface Context {
  batchSize: number;
  concurrency: number;
  signal?: AbortSignal;
  projection?: string[];
  schemaOnly?: boolean;
}
export function integer(value: number, name: string, min = 0): number {
  if (!Number.isSafeInteger(value) || value < min)
    throw new RangeError(`${name} must be an integer >= ${min}`);
  return value;
}
export function context(options: ExecutionOptions = {}): Context {
  options.signal?.throwIfAborted();
  return {
    batchSize: integer(options.batchSize ?? 256, "batchSize", 1),
    concurrency: integer(options.concurrency ?? 8, "concurrency", 1),
    signal: options.signal,
  };
}

export function namesOf(rows: readonly Row[]): string[] {
  const names = new Set<string>();
  for (const row of rows) {
    if (!row || typeof row !== "object" || Array.isArray(row))
      throw new TypeError("Expected row objects");
    for (const key of Object.keys(row)) names.add(key);
  }
  return [...names];
}
export function unique(names: readonly string[]): string[] {
  const seen = new Set<string>();
  for (const name of names) {
    if (typeof name !== "string" || !name)
      throw new TypeError("Column names must be nonempty strings");
    if (seen.has(name))
      throw new Error(
        `Duplicate column: ${name}. Use alias() to give outputs distinct names.`,
      );
    seen.add(name);
  }
  return [...seen];
}
export function requireColumns(
  names: readonly string[],
  requested: readonly string[],
) {
  for (const name of requested)
    if (!names.includes(name)) {
      throw new Error(
        `Unknown column "${name}". Available columns: ${names.join(", ")}`,
      );
    }
}
export function valueAt(row: Row, name: string): unknown {
  return Object.hasOwn(row, name) ? (row[name] ?? null) : null;
}
export function project(row: Row, names: readonly string[]): Row {
  return Object.fromEntries(names.map((name) => [name, valueAt(row, name)]));
}
export function rowsFromColumns(
  names: readonly string[],
  columns: readonly (ArrayLike<unknown> | undefined)[],
  start: number,
  stop: number,
  source?: readonly Row[],
): Row[] {
  // Define own properties once per batch, including names such as "__proto__".
  const shape = Object.fromEntries(names.map((name) => [name, null]));
  const rows: Row[] = [];
  for (let i = start; i < stop; i++) {
    const row: Row = { ...shape };
    for (let j = 0; j < names.length; j++) {
      const input = columns[j];
      row[names[j]] = input
        ? (input[i] ?? null)
        : valueAt(source![i], names[j]);
    }
    rows.push(row);
  }
  return rows;
}
export function asColumns(
  names: string[],
  rows: Row[],
): Record<string, unknown[]> {
  return Object.fromEntries(
    names.map((name) => [name, rows.map((row) => valueAt(row, name))]),
  );
}
export function listValue(value: unknown): readonly unknown[] {
  if (Array.isArray(value)) return value;
  if (ArrayBuffer.isView(value) && !(value instanceof DataView))
    return Array.from(value as unknown as ArrayLike<unknown>);
  throw new TypeError("Expected a list or typed array");
}
export function numberValue(value: unknown): number {
  if (typeof value !== "number")
    throw new TypeError(`Expected a number, got ${typeof value}`);
  return value;
}
export function stringValue(value: unknown): string {
  if (typeof value !== "string")
    throw new TypeError(`Expected a string, got ${typeof value}`);
  return value;
}
export function bool(value: unknown): boolean | null {
  if (value == null || typeof value === "boolean") return value ?? null;
  throw new TypeError("Expected a boolean predicate");
}

// Type tags and length-delimited containers keep composite keys unambiguous.
export function key(value: unknown): string {
  if (value == null) return "null";
  if (typeof value === "string") return JSON.stringify(value);
  if (typeof value === "bigint") return value + "n";
  if (typeof value === "boolean" || typeof value === "number")
    return String(value);
  if (value instanceof Date) return "D" + value.getTime();
  if (value instanceof Uint8Array)
    return "B" + Buffer.from(value).toString("base64");
  if (value instanceof Tensor) return "T" + key(value.toArray());
  if (Array.isArray(value) || ArrayBuffer.isView(value))
    return "[" + Array.from(listValue(value), key).join(",") + "]";
  if (
    typeof value === "object" &&
    (Object.getPrototypeOf(value) === Object.prototype ||
      Object.getPrototypeOf(value) === null)
  ) {
    return (
      "{" +
      Object.keys(value)
        .sort()
        .map((k) => key(k) + ":" + key((value as Row)[k]))
        .join(",") +
      "}"
    );
  }
  throw new TypeError("Expected a scalar, list or struct key");
}
export function equal(a: unknown, b: unknown): boolean {
  return (
    a === b ||
    (typeof a === "object" && typeof b === "object" && key(a) === key(b)) ||
    (Number.isNaN(a) && Number.isNaN(b))
  );
}
export function compare(a: unknown, b: unknown): number {
  if (equal(a, b)) return 0;
  if (a == null || Number.isNaN(a)) return 1;
  if (b == null || Number.isNaN(b)) return -1;
  // A sorted column can cross the safe integer boundary. Relational
  // comparisons preserve all bigint bits even when the other side is a number.
  if (
    (typeof a === "bigint" && typeof b === "number") ||
    (typeof b === "bigint" && typeof a === "number")
  )
    return a < b ? -1 : a > b ? 1 : 0;
  if (typeof a !== typeof b)
    throw new TypeError("Cannot order values of different types");
  if (typeof a === "string" && typeof b === "string") {
    // UTF-8 binary order follows code points. Comparing UTF-16 code units
    // places supplementary characters ahead of U+E000 through U+FFFF.
    const end = Math.min(a.length, b.length);
    for (let i = 0; i < end;) {
      const left = a.codePointAt(i)!;
      const right = b.codePointAt(i)!;
      if (left !== right) return left < right ? -1 : 1;
      i += left > 0xffff ? 2 : 1;
    }
    return a.length < b.length ? -1 : 1;
  }
  if (typeof a === "object" && !(a instanceof Date))
    return key(a) < key(b) ? -1 : 1;
  return a < b ? -1 : 1;
}
export interface SortOptions {
  desc?: boolean | readonly boolean[];
  nullsFirst?: boolean | readonly boolean[];
}
export function comparator(count: number, options: SortOptions) {
  const unpack = (value: boolean | readonly boolean[] | undefined) => {
    if (Array.isArray(value) && value.length !== count)
      throw new Error("Expected one sort option per sort key");
    return Array.from({ length: count }, (_, i) =>
      typeof value === "boolean" ? value : value?.[i],
    );
  };
  const desc = unpack(options.desc),
    first = unpack(options.nullsFirst);
  return (left: unknown[], right: unknown[]) => {
    for (let k = 0; k < count; k++) {
      const a = left[k],
        b = right[k];
      if (a == null && b == null) continue;
      if (a == null || b == null)
        return (a == null ? -1 : 1) * ((first[k] ?? desc[k]) ? 1 : -1);
      const c = compare(a, b);
      if (c) return desc[k] ? -c : c;
    }
    return 0;
  };
}

export function ordering(vectors: unknown[][], options: SortOptions) {
  const cmp = comparator(vectors.length, options);
  const rows = Array.from({ length: vectors[0]?.length ?? 0 }, (_, i) =>
    vectors.map((v) => v[i]),
  );
  return (i: number, j: number) => cmp(rows[i], rows[j]);
}

export async function concurrent<T, U>(
  values: readonly T[],
  concurrency: number,
  signal: AbortSignal | undefined,
  fn: (value: T, index: number) => MaybePromise<U>,
): Promise<U[]> {
  const out = new Array<U>(values.length);
  let cursor = 0,
    failed = false;
  async function worker() {
    while (!failed && cursor < values.length) {
      signal?.throwIfAborted();
      const index = cursor++;
      try {
        out[index] = await fn(values[index], index);
      } catch (error) {
        failed = true;
        throw error;
      }
    }
  }
  await Promise.all(
    Array.from(
      {
        length: Math.min(values.length, integer(concurrency, "concurrency", 1)),
      },
      worker,
    ),
  );
  return out;
}

export type DType =
  | "null"
  | "bool"
  | "int"
  | "float"
  | "bigint"
  | "string"
  | "binary"
  | "timestamp"
  | "list"
  | "struct"
  | "tensor"
  | "embedding"
  | "image"
  | "audio"
  | "video"
  | "document"
  | "file"
  | "mixed";
export interface Field {
  name: string;
  type: DType;
  nullable: boolean;
  shape?: number[];
}
export function inferType(value: unknown): DType {
  if (value == null) return "null";
  if (value instanceof Date) return "timestamp";
  if (value instanceof Tensor) return "tensor";
  if (value instanceof Uint8Array) return "binary";
  if (value instanceof Float32Array || value instanceof Float64Array)
    return "embedding";
  if (Array.isArray(value) || ArrayBuffer.isView(value)) return "list";
  if (typeof value === "number")
    return Number.isSafeInteger(value) ? "int" : "float";
  if (typeof value === "string") return "string";
  if (typeof value === "bigint") return "bigint";
  if (typeof value === "boolean") return "bool";
  const kind = (value as Row).kind;
  if (
    kind === "image" ||
    kind === "audio" ||
    kind === "video" ||
    kind === "file" ||
    kind === "document"
  )
    return kind;
  return "struct";
}
export function field(name: string, values: unknown[]): Field {
  const types = new Set(values.map(inferType));
  const nullable = types.delete("null") || values.length === 0;
  if (types.has("float")) types.delete("int");
  const type = types.size > 1 ? "mixed" : ([...types][0] ?? "null");
  const shapes = new Set<string>();
  if (type === "embedding" || type === "tensor" || type === "image") {
    for (const x of values)
      if (x != null)
        shapes.add(
          JSON.stringify(
            x instanceof Tensor
              ? x.shape
              : type === "image"
                ? [(x as Row).height, (x as Row).width, 4]
                : [(x as Float32Array).length],
          ),
        );
  }
  return {
    name,
    type,
    nullable,
    ...(shapes.size === 1 ? { shape: JSON.parse([...shapes][0]) } : {}),
  };
}
