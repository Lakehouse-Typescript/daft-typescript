export interface JsonNumberOptions {
  /** Plain integer tokens outside the safe number range default to bigint. */
  largeIntegers?: "bigint" | "string" | "number";
}

export function jsonParser({ largeIntegers = "bigint" }: JsonNumberOptions) {
  if (largeIntegers === "number") {
    return (text: string): unknown => JSON.parse(text);
  }
  if (largeIntegers !== "bigint" && largeIntegers !== "string") {
    throw new TypeError(
      "Expected largeIntegers to be bigint, string or number",
    );
  }
  function revive(_key: string, value: unknown, context?: { source?: string }) {
    if (typeof value !== "number" || Number.isSafeInteger(value)) {
      return value;
    }
    // The parsed number may already have lost digits. Read the original token.
    const token = context?.source;
    if (token === undefined) {
      throw new Error("JSON number source is unavailable");
    }
    if (!/^-?\d+$/.test(token)) {
      return value;
    }
    return largeIntegers === "string" ? token : BigInt(token);
  }
  // Ordinary records can use the native parser without a reviver walk.
  return (text: string): unknown =>
    /\d{16}/.test(text) ? JSON.parse(text, revive) : JSON.parse(text);
}
