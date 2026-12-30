import {
  compare,
  equal,
  listValue,
  numberValue,
  stringValue,
} from "../core.js";
import { reduce } from "../aggregate.js";
import { jsonParser, type JsonNumberOptions } from "../json.js";
import type { Expr } from "../expr.js";
export type CastType =
  | "int"
  | "int32"
  | "int64"
  | "float"
  | "float32"
  | "float64"
  | "string"
  | "utf8"
  | "bool"
  | "boolean"
  | "binary"
  | "timestamp"
  | "date"
  | "bigint";
function numericValue(x: unknown, type: CastType) {
  if (typeof x === "string" && !x.trim()) {
    return;
  }
  const n = Number(x);
  if (!Number.isFinite(n)) {
    return;
  }
  if (type.startsWith("float")) {
    return type === "float32" ? Math.fround(n) : n;
  }
  if (
    !Number.isSafeInteger(Math.trunc(n)) ||
    (type === "int32" && (n < -(2 ** 31) || n >= 2 ** 31))
  ) {
    return;
  }
  return Math.trunc(n);
}
function booleanValue(x: unknown, type: "bool" | "boolean") {
  if (x === true || x === "true" || x === 1) {
    return true;
  }
  if (x === false || x === "false" || x === 0) {
    return false;
  }
  throw new TypeError(`Cannot cast ${String(x)} to ${type}`);
}
export function castValue(x: unknown, type: CastType): unknown {
  switch (type) {
    case "string":
    case "utf8":
      return x instanceof Uint8Array
        ? new TextDecoder("utf8", { fatal: true, ignoreBOM: true }).decode(x)
        : String(x);
    case "binary":
      return x instanceof Uint8Array
        ? x
        : new TextEncoder().encode(stringValue(x));
    case "bool":
    case "boolean":
      return booleanValue(x, type);
    case "bigint":
      return BigInt(x as string | number | bigint);
    case "date":
    case "timestamp": {
      const d = new Date(x as string | number);
      if (Number.isNaN(d.getTime())) {
        break;
      }
      if (type === "date") {
        d.setUTCHours(0, 0, 0, 0);
      }
      return d;
    }
    case "int":
    case "int32":
    case "int64":
    case "float":
    case "float32":
    case "float64": {
      const value = numericValue(x, type);
      if (value !== undefined) {
        return value;
      }
      break;
    }
  }
  throw new TypeError(`Cannot cast ${String(x)} to ${type}`);
}
export function arithmetic(
  a: unknown,
  b: unknown,
  op: "+" | "-" | "*" | "/" | "%" | "**",
) {
  if (op === "+" && typeof a === "string" && typeof b === "string") {
    return a + b;
  }
  if (typeof a === "bigint" && typeof b === "bigint") {
    switch (op) {
      case "+":
        return a + b;
      case "-":
        return a - b;
      case "*":
        return a * b;
      case "/":
        return a / b;
      case "%":
        return a % b;
      case "**":
        return a ** b;
    }
  }
  const x = numberValue(a),
    y = numberValue(b);
  switch (op) {
    case "+":
      return x + y;
    case "-":
      return x - y;
    case "*":
      return x * y;
    case "/":
      return x / y;
    case "%":
      return x % y;
    case "**":
      return x ** y;
  }
}

export function strMethods(input: Expr) {
  const map = <R>(fn: (s: string) => R) =>
    input.apply((x) => fn(stringValue(x)));
  return {
    lower: () => map((x) => x.toLowerCase()),
    upper: () => map((x) => x.toUpperCase()),
    strip: () => map((x) => x.trim()),
    length: () => map((x) => [...x].length),
    lengthBytes: () => map((x) => Buffer.byteLength(x)),
    startsWith: (s: string) => map((x) => x.startsWith(s)),
    endsWith: (s: string) => map((x) => x.endsWith(s)),
    contains: (s: string) => map((x) => x.includes(s)),
    split: (by: string | RegExp) => map((x) => x.split(by)),
    replace: (pattern: string | RegExp, replacement: string) =>
      map((x) =>
        typeof pattern === "string"
          ? x.replaceAll(pattern, replacement)
          : x.replace(pattern, replacement),
      ),
    match: (pattern: string | RegExp) =>
      map((x) => new RegExp(pattern).test(x)),
    extract: (pattern: string | RegExp, group = 0) =>
      map((x) => new RegExp(pattern).exec(x)?.[group] ?? null),
    slice: (start: number, end?: number) =>
      map((x) => [...x].slice(start, end).join("")),
    normalize: (form: "NFC" | "NFD" | "NFKC" | "NFKD" = "NFC") =>
      map((x) => x.normalize(form)),
    json: (options: JsonNumberOptions = {}) => map(jsonParser(options)),
  };
}
export function listMethods(input: Expr) {
  const map = <R>(fn: (v: readonly unknown[]) => R) =>
    input.apply((x) => fn(listValue(x)));
  return {
    length: () => map((v) => v.length),
    count: () => map((v) => reduce(v, "count")),
    get: (i: number, fallback?: unknown) => input.get(i, fallback),
    contains: (x: unknown) => map((v) => v.some((y) => equal(x, y))),
    join: (sep: string) => map((v) => v.join(sep)),
    distinct: () => map((v) => reduce(v, "set")),
    sum: () => map((v) => reduce(v, "sum")),
    mean: () => map((v) => reduce(v, "mean")),
    min: () => map((v) => reduce(v, "min")),
    max: () => map((v) => reduce(v, "max")),
    sort: (desc = false) =>
      map((v) => [...v].sort((a, b) => compare(a, b) * (desc ? -1 : 1))),
    slice: (start: number, end?: number) => map((v) => v.slice(start, end)),
    flatten: () => map((v) => v.flat()),
    map: <R>(fn: (x: unknown, i: number) => R) => map((v) => v.map(fn)),
    filter: (fn: (x: unknown, i: number) => boolean) =>
      map((v) => v.filter(fn)),
  };
}
export function dtMethods(input: Expr) {
  const part = (fn: (date: Date) => number) =>
    input.apply((x) => fn(castValue(x, "timestamp") as Date));
  return {
    year: () => part((d) => d.getUTCFullYear()),
    month: () => part((d) => d.getUTCMonth() + 1),
    day: () => part((d) => d.getUTCDate()),
    hour: () => part((d) => d.getUTCHours()),
    minute: () => part((d) => d.getUTCMinutes()),
    second: () => part((d) => d.getUTCSeconds()),
    dayOfWeek: () => part((d) => (d.getUTCDay() + 6) % 7),
    date: () => input.cast("date"),
    epochMs: () => part((d) => d.getTime()),
  };
}
