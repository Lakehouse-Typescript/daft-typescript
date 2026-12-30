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
  /** Arrow tables can retain short records instead of copying into fixed-size pages. */
  keepArrowBatches?: boolean;
}
export function integer(value: number, name: string, min = 0): number {
  if (!Number.isSafeInteger(value) || value < min) {
    throw new RangeError(`${name} must be an integer >= ${min}`);
  }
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
    if (!row || typeof row !== "object" || Array.isArray(row)) {
      throw new TypeError("Expected row objects");
    }
    for (const key of Object.keys(row)) {
      names.add(key);
    }
  }
  return [...names];
}
export function unique(names: readonly string[]): string[] {
  const seen = new Set<string>();
  for (const name of names) {
    if (typeof name !== "string" || !name) {
      throw new TypeError("Column names must be nonempty strings");
    }
    if (seen.has(name)) {
      throw new Error(
        `Duplicate column: ${name}. Use alias() to give outputs distinct names.`,
      );
    }
    seen.add(name);
  }
  return [...seen];
}
export function requireColumns(
  names: readonly string[],
  requested: readonly string[],
) {
  for (const name of requested) {
    if (!names.includes(name)) {
      throw new Error(
        `Unknown column "${name}". Available columns: ${names.join(", ")}`,
      );
    }
  }
}
export function valueAt(row: Row, name: string): unknown {
  return Object.hasOwn(row, name) ? (row[name] ?? null) : null;
}
export function project(row: Row, names: readonly string[]): Row {
  return Object.fromEntries(names.map((name) => [name, valueAt(row, name)]));
}
export function columnReader(
  names: readonly string[],
  columns: readonly ArrayLike<unknown>[],
  start: number,
): (i: number) => Row {
  if (names.length === 1) {
    const name = names[0],
      values = columns[0];
    return (i) => ({ [name]: values[start + i] ?? null });
  }
  // Define own properties once per batch, including names such as "__proto__".
  const shape = Object.fromEntries(names.map((name) => [name, null]));
  return (i) => {
    const row: Row = { ...shape };
    for (let j = 0; j < names.length; j++) {
      row[names[j]] = columns[j][start + i] ?? null;
    }
    return row;
  };
}
export function listValue(value: unknown): readonly unknown[] {
  if (Array.isArray(value)) {
    return value;
  }
  if (ArrayBuffer.isView(value) && !(value instanceof DataView)) {
    return Array.from(value as unknown as ArrayLike<unknown>);
  }
  throw new TypeError("Expected a list or typed array");
}
export function numberValue(value: unknown): number {
  if (typeof value !== "number") {
    throw new TypeError(`Expected a number, got ${typeof value}`);
  }
  return value;
}
export function stringValue(value: unknown): string {
  if (typeof value !== "string") {
    throw new TypeError(`Expected a string, got ${typeof value}`);
  }
  return value;
}
export function bool(value: unknown): boolean | null {
  if (value == null || typeof value === "boolean") {
    return value ?? null;
  }
  throw new TypeError("Expected a boolean predicate");
}

function isStruct(value: unknown): value is Row {
  return (
    value != null &&
    typeof value === "object" &&
    (Object.getPrototypeOf(value) === Object.prototype ||
      Object.getPrototypeOf(value) === null)
  );
}

// Type tags and length-delimited containers keep composite keys unambiguous.
export function key(value: unknown): string {
  if (value == null) {
    return "null";
  }
  if (typeof value === "string") {
    return JSON.stringify(value);
  }
  if (typeof value === "bigint") {
    return value + "n";
  }
  if (typeof value === "boolean" || typeof value === "number") {
    return String(value);
  }
  if (value instanceof Date) {
    return "D" + value.getTime();
  }
  if (value instanceof Uint8Array) {
    return "B" + Buffer.from(value).toString("base64");
  }
  if (value instanceof Tensor) {
    return "T" + key(value.toArray());
  }
  if (Array.isArray(value) || ArrayBuffer.isView(value)) {
    return "[" + Array.from(listValue(value), key).join(",") + "]";
  }
  if (isStruct(value)) {
    return (
      "{" +
      Object.keys(value)
        .sort()
        .map((k) => key(k) + ":" + key(value[k]))
        .join(",") +
      "}"
    );
  }
  throw new TypeError("Expected a scalar, list or struct key");
}
// Map and Set already distinguish numeric types and handle NaN and signed
// zero like key(). Keep strings encoded to distinguish them from nested keys.
export function lookupKey(value: unknown) {
  if (
    typeof value === "number" ||
    typeof value === "bigint" ||
    typeof value === "boolean"
  ) {
    return value;
  }
  return key(value);
}
export type LookupKey = ReturnType<typeof lookupKey>;
export function equal(a: unknown, b: unknown): boolean {
  return (
    a === b ||
    (typeof a === "object" && typeof b === "object" && key(a) === key(b)) ||
    (Number.isNaN(a) && Number.isNaN(b))
  );
}
// UTF-8 binary order follows code points, including supplementary characters.
function compareText(a: string, b: string): number {
  const end = Math.min(a.length, b.length);
  for (let i = 0; i < end;) {
    const left = a.codePointAt(i)!;
    const right = b.codePointAt(i)!;
    if (left !== right) {
      return left < right ? -1 : 1;
    }
    i += left > 0xffff ? 2 : 1;
  }
  return a.length - b.length;
}

function isList(value: unknown): value is ArrayLike<unknown> {
  return (
    Array.isArray(value) ||
    (ArrayBuffer.isView(value) &&
      !(value instanceof DataView) &&
      !(value instanceof Uint8Array))
  );
}

// Hash keys encode identity. Ordering compares the original values so that
// numeric magnitude, binary prefixes and nested nulls survive each level.
export function compare(a: unknown, b: unknown): number {
  if (a === b) {
    return 0;
  }
  if (a == null || b == null) {
    return Number(a == null) - Number(b == null);
  }
  if (
    (typeof a === "number" || typeof a === "bigint") &&
    (typeof b === "number" || typeof b === "bigint")
  ) {
    // Relational operators preserve bigint precision across the safe integer boundary.
    if (a < b) {
      return -1;
    }
    if (a > b) {
      return 1;
    }
    return Number(Number.isNaN(a)) - Number(Number.isNaN(b));
  }
  if (typeof a === "boolean" && typeof b === "boolean") {
    return a ? 1 : -1;
  }
  if (typeof a === "string" && typeof b === "string") {
    return compareText(a, b);
  }
  if (a instanceof Date && b instanceof Date) {
    return compare(a.getTime(), b.getTime());
  }
  if (a instanceof Uint8Array && b instanceof Uint8Array) {
    return Buffer.compare(a, b);
  }
  if (a instanceof Tensor && b instanceof Tensor) {
    return a.ndim - b.ndim || compare(a.toArray(), b.toArray());
  }
  return compareNested(a, b);
}
function compareNested(a: unknown, b: unknown): number {
  if (isList(a) && isList(b)) {
    const end = Math.min(a.length, b.length);
    for (let i = 0; i < end; i++) {
      const order = compare(a[i], b[i]);
      if (order) {
        return order;
      }
    }
    return a.length - b.length;
  }
  if (isStruct(a) && isStruct(b)) {
    const left = Object.keys(a).sort(compareText);
    const right = Object.keys(b).sort(compareText);
    const end = Math.min(left.length, right.length);
    for (let i = 0; i < end; i++) {
      const order =
        compareText(left[i], right[i]) || compare(a[left[i]], b[right[i]]);
      if (order) {
        return order;
      }
    }
    return left.length - right.length;
  }
  throw new TypeError("Cannot order values of different types");
}
export interface SortOptions {
  desc?: boolean | readonly boolean[];
  nullsFirst?: boolean | readonly boolean[];
}
export function comparator(count: number, options: SortOptions) {
  const unpack = (value: boolean | readonly boolean[] | undefined) => {
    if (Array.isArray(value) && value.length !== count) {
      throw new Error("Expected one sort option per sort key");
    }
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
      if (a == null && b == null) {
        continue;
      }
      if (a == null || b == null) {
        return (a == null ? -1 : 1) * ((first[k] ?? desc[k]) ? 1 : -1);
      }
      const c = compare(a, b);
      if (c) {
        return desc[k] ? -c : c;
      }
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
  if (value == null) {
    return "null";
  }
  if (value instanceof Date) {
    return "timestamp";
  }
  if (value instanceof Tensor) {
    return "tensor";
  }
  if (value instanceof Uint8Array) {
    return "binary";
  }
  if (value instanceof Float32Array || value instanceof Float64Array) {
    return "embedding";
  }
  if (Array.isArray(value) || ArrayBuffer.isView(value)) {
    return "list";
  }
  if (typeof value === "number") {
    return Number.isSafeInteger(value) ? "int" : "float";
  }
  if (typeof value === "string") {
    return "string";
  }
  if (typeof value === "bigint") {
    return "bigint";
  }
  if (typeof value === "boolean") {
    return "bool";
  }
  const kind = (value as Row).kind;
  if (
    kind === "image" ||
    kind === "audio" ||
    kind === "video" ||
    kind === "file" ||
    kind === "document"
  ) {
    return kind;
  }
  return "struct";
}
export class FieldInference {
  type: DType = "null";
  private nullable = false;
  private shape?: number[] | null;

  constructor(readonly name: string) {}

  add(value: unknown) {
    if (value == null) {
      this.nullable = true;
      return;
    }
    if (this.type === "mixed") {
      return;
    }
    const type = inferType(value);
    if (this.type === "null") {
      this.type = type;
    } else if (this.type !== type) {
      this.type =
        (this.type === "int" && type === "float") ||
        (this.type === "float" && type === "int")
          ? "float"
          : "mixed";
      this.shape = null;
    }
    if (this.shape === null) {
      return;
    }
    let shape: readonly number[];
    if (value instanceof Tensor) {
      shape = value.shape;
    } else if (type === "image") {
      const { height, width } = value as { height: number; width: number };
      shape = [height, width, 4];
    } else if (type === "embedding") {
      shape = [(value as Float32Array).length];
    } else {
      return;
    }
    if (!this.shape) {
      this.shape = [...shape];
    } else if (
      this.shape.length !== shape.length ||
      shape.some((n, i) => n !== this.shape![i])
    ) {
      this.shape = null;
    }
  }

  finish(): Field {
    return {
      name: this.name,
      type: this.type,
      nullable: this.nullable || this.type === "null",
      ...(this.shape ? { shape: this.shape } : {}),
    };
  }
}

export function field(name: string, values: unknown[]): Field {
  const state = new FieldInference(name);
  for (const value of values) {
    state.add(value);
  }
  return state.finish();
}
