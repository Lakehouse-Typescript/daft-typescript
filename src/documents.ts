import { Parser } from "htmlparser2";
import { FileRef, bytes, type DownloadOptions } from "./files.js";
import { integer } from "./core.js";

export type DocumentFormat = "text" | "html" | "markdown" | "pdf";
export interface DocumentValue {
  kind: "document";
  format: DocumentFormat;
  text: string;
  pages: string[];
}
export interface DocumentOptions extends DownloadOptions {
  format?: DocumentFormat;
  maxPages?: number;
}
function htmlText(source: string) {
  let text = "",
    skip = 0;
  const hidden = new Set(["script", "style", "head", "template", "noscript"]);
  const blocks = new Set([
    "p",
    "br",
    "div",
    "li",
    "tr",
    "h1",
    "h2",
    "h3",
    "h4",
    "h5",
    "h6",
    "section",
    "article",
    "pre",
    "hr",
  ]);
  const parser = new Parser({
    onopentag(name) {
      if (hidden.has(name)) {
        skip++;
      }
      if (!skip && blocks.has(name)) {
        text += "\n";
      }
    },
    ontext(chunk) {
      if (!skip) {
        text += chunk.replace(/\s+/gu, " ");
      }
    },
    onclosetag(name) {
      if (hidden.has(name) && skip) {
        skip--;
      }
      if (!skip && blocks.has(name)) {
        text += "\n";
      }
    },
  });
  parser.end(source);
  return text
    .split("\n")
    .map((x) => x.trim())
    .filter(Boolean)
    .join("\n");
}
function detectFormat(header: string, mime?: string): DocumentFormat {
  if (header.startsWith("%PDF-")) {
    return "pdf";
  }
  if (
    mime === "text/html" ||
    /^\s*<(?:!doctype html|html|head|body|p|div)\b/i.test(header)
  ) {
    return "html";
  }
  return mime === "text/markdown" ? "markdown" : "text";
}
export async function decodeDocumentValue(
  value: unknown,
  options: DocumentOptions = {},
  signal?: AbortSignal,
): Promise<DocumentValue> {
  const data =
    typeof value === "string"
      ? new TextEncoder().encode(value)
      : await bytes(value, options, signal);
  const mime = value instanceof FileRef ? value.mimeType : undefined;
  const header = new TextDecoder().decode(data.subarray(0, 512));
  const format = options.format ?? detectFormat(header, mime);
  let pages: string[];
  if (format === "pdf") {
    const { extractText, getDocumentProxy } = await import("unpdf").catch(
      (error: unknown) => {
        if (
          error instanceof Error &&
          "code" in error &&
          error.code === "ERR_MODULE_NOT_FOUND" &&
          error.message.includes("'unpdf'")
        ) {
          throw new Error("For PDF extraction, run npm install unpdf", {
            cause: error,
          });
        }
        throw error;
      },
    );
    const doc = await getDocumentProxy(new Uint8Array(data));
    try {
      if (doc.numPages > integer(options.maxPages ?? 1000, "maxPages", 1)) {
        throw new RangeError("PDF exceeds maxPages");
      }
      pages = (await extractText(doc, { mergePages: false })).text;
    } finally {
      await doc.loadingTask.destroy();
    }
  } else {
    const text = new TextDecoder("utf-8", { fatal: true }).decode(data);
    pages = format === "html" ? [htmlText(text)] : text.split("\f");
  }
  return { kind: "document", format, pages, text: pages.join("\n\n") };
}
export function asDocument(value: unknown) {
  if ((value as DocumentValue)?.kind !== "document") {
    throw new TypeError("Expected a decoded document");
  }
  return value as DocumentValue;
}
export function chunkText(text: string, size = 512, overlap = 0) {
  integer(size, "size", 1);
  integer(overlap, "overlap");
  if (overlap >= size) {
    throw new RangeError("Chunk overlap must be smaller than chunk size");
  }
  const chars = [...text],
    chunks: string[] = [];
  for (let start = 0; start < chars.length; start += size - overlap) {
    chunks.push(chars.slice(start, start + size).join(""));
    if (start + size >= chars.length) {
      break;
    }
  }
  return chunks;
}
