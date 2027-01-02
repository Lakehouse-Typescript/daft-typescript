import {
  type Row,
  type Expr,
  type ImageValue,
  type MediaCodec,
  type ParquetSourceFactory,
  type ParquetStreamOptions,
  type PivotLabel,
  type ImageCodec,
  type DataFrame,
  type ArrowSource,
  type ArrowBatchSource,
  fromArrow,
  type ReadArrowOptions,
  type ArrowStreamOptions,
  col,
  fromColumns,
  fromRows,
  decodeImage,
  decodeAudio,
  embedImage,
  embedText,
  udf,
  batchUdf,
  sql,
  readParquet,
  toParquetStream,
  readArrow,
  rowNumber,
} from "daft-typescript";

import type { RecordBatch } from "arrow-typescript";
import type { Tensor } from "pytorch-typescript";
const items = fromColumns({ name: ["a", "b"], count: new Int32Array([1, 2]) });
const n: Expr<number> = col<number>("count").map((x) => x + 1);
const size = udf((s: string, k: number) => s.length * k);
const trim = batchUdf((v: string[]) => v.map((s) => s.trim()));
const sorted: DataFrame = items
  .withColumns({
    size: size(col<string>("name"), n),
    text: trim(col<string>("name")),
    rank: rowNumber().over({ orderBy: "count" }),
  })
  .sort(["size", "text"], { desc: [true, false] });
const rows: Promise<Row[]> = sorted.collect();
const e: Expr<Float32Array> = embedText("text", (values) =>
  values.map((s) => [s.length, 1]),
);
const feat: Expr<Tensor> = decodeImage("data").image.toTensor({
  layout: "CHW",
});
const query = sql("select * from t", { t: readParquet("data.parquet") });
const parts: ParquetSourceFactory = async function* ({ signal }) {
  signal?.throwIfAborted();
  yield "first.parquet";
  yield {
    size: 128,
    readRange: (offset, length) => new Uint8Array(length).fill(offset),
  };
};
const partitions: DataFrame = readParquet(parts);
const parquet: ParquetStreamOptions = {
  schema: [
    { name: "name", type: "string" },
    { name: "count", type: "int" },
  ],
  batchRows: 512,
  batchSize: 128,
  compression: "snappy",
};
const stream: AsyncIterable<Uint8Array> = items.toParquetStream(parquet);
const parquetChunks: AsyncGenerator<Uint8Array> = toParquetStream(
  items,
  parquet,
);
export { stream, parquetChunks };
// @ts-expect-error Streaming requires known field types.
items.toParquetStream({ batchRows: 512 });
void partitions.joinAsof(readParquet("quotes.parquet"), {
  on: "timestamp",
  tolerance: 5_000n,
});
// @ts-expect-error Listing factories yield file sources, not individual rows.
readParquet(async function* () {
  yield { id: 1 };
});
export { n, rows, e, feat, query, partitions };
export function media(codec: MediaCodec, images: ImageCodec) {
  const decoded: Expr<ImageValue> = decodeImage("bytes", { codec: images });
  return fromRows([{ bytes: new Uint8Array() }]).select(
    embedImage(decoded, (inputs) =>
      inputs.map((i) => [i.width, i.height]),
    ).alias("dims"),
    decodeAudio("bytes", { codec }).audio.metadata().alias("audio"),
  );
}

interface Entry {
  id: number;
  label?: string;
}
const entries: Entry[] = [{ id: 1, label: "A" }, { id: 2 }];
const typed = fromRows(entries);
const ids: Promise<{ id: number }[]> = typed
  .filter(typed.col("id").gt(0))
  .select("id")
  .limit(1)
  .collect();
const names: Promise<(string | null)[]> = typed
  .toColumns()
  .then((c) => c.label);
const transformed: Promise<{ count: number; upper: string | null }[]> = items
  .withColumn(
    "upper",
    items.col("name").map((s) => s.toUpperCase()),
  )
  .sort("name")
  .select("count", "upper")
  .collect();
export { ids, names, transformed };

void items.writeCsv("items.csv", { batchSize: 32 });
void items.writeJson("items.jsonl", { batchSize: 32 });

void items.writeLance("items.lance", { mode: "append", batchSize: 32 });
void items.writeLance("items.lance", { mode: "resume", key: "name" });
// @ts-expect-error Replaying a source requires an identity column.
void items.writeLance("items.lance", { mode: "resume" });

const pivotLabels = [
  { value: null, name: "missing" },
  { value: "null", name: "literal" },
  "other",
] as const satisfies readonly PivotLabel[];
void typed.pivot("id", "label", "id", "sum", pivotLabels);
// @ts-expect-error A typed pivot value also needs an output name.
void typed.pivot("id", "label", "id", "sum", [{ value: null }]);

const streamOptions: ArrowStreamOptions = {
  batchSize: 64,
  compression: "lz4",
  dictionaryColumns: ["name"],
};
const chunks: AsyncIterable<Uint8Array> = items.toArrowStream(streamOptions);
const batches: AsyncIterable<RecordBatch> = items.intoArrowBatches({
  batchSize: 32,
});
void items.writeArrow("items.arrows", { ...streamOptions, format: "stream" });
export { chunks, batches };

export function arrowLookups(
  bytes: Uint8Array | ArrayBuffer,
  stops: DataFrame,
) {
  return readArrow(bytes).select("trip", "station").join(stops, "station");
}

export function arrowRanges(bytes: Uint8Array, signal: AbortSignal) {
  const options: ReadArrowOptions = {
    maxConcurrentReads: 2,
    signal,
    maxDecodedBytes: 4_194_304,
  };
  const frame: DataFrame = readArrow(
    {
      size: bytes.length,
      readRange(offset, length, request) {
        request?.throwIfAborted();
        return bytes.subarray(offset, offset + length);
      },
    },
    options,
  );
  const positioned: ArrowSource = {
    size: bytes.length,
    readAt: async (start, length) => bytes.slice(start, start + length),
  };
  const other: DataFrame = readArrow(positioned);
  // @ts-expect-error A range reader returns byte views.
  readArrow({ size: 8, readRange: () => 42 });
  return [frame, other];
}

export function scanArrowBatches(batch: RecordBatch) {
  const records: ArrowBatchSource = (options) =>
    fromArrow(batch).intoArrowBatches(options);
  const query: DataFrame = fromArrow(records);
  // @ts-expect-error Use a factory to give each action a fresh stream.
  fromArrow(query.intoArrowBatches());
  return query;
}

const amounts = fromRows([{ price: 2 }, { price: null }]).col("price");
amounts.map((v) => v.toFixed());
amounts.mapBatches((xs) => xs.map((v) => v.toFixed()), { skipNulls: true });
amounts.map((v) => v?.toFixed() ?? "missing", { skipNulls: false });
const skipNulls: boolean = Math.random() > 0.5;
// @ts-expect-error The scalar can be null.
amounts.map((v) => v.toFixed(), { skipNulls: false });
// @ts-expect-error A dynamic option can include nulls in the batch.
amounts.mapBatches((xs) => xs.map((v) => v.toFixed()), { skipNulls });
// @ts-expect-error Each argument may be null independently.
udf((x: number | null, y: number) => (x ?? 0) + y, { skipNulls: false });
// @ts-expect-error Batch functions also receive nulls.
batchUdf((xs: number[]) => xs, { skipNulls: false });
udf((n: number | null) => n ?? 0, { skipNulls: false })(amounts);
batchUdf((xs: (number | null)[]) => xs.map((n) => n ?? 0), { skipNulls })(
  amounts,
);

export async function columnContracts(key: "id" | "label", dynamic: string) {
  typed.col("label").aggregate((values) => {
    // @ts-expect-error Aggregate inputs include null positions.
    values.map((value) => value.toUpperCase());
    return values.map((value) => value?.toUpperCase());
  });
  const [row] = await typed.withColumn(key, 1).collect();
  // @ts-expect-error Writing id keeps the original label.
  row!.label.toFixed();
  const [other] = await typed.withColumn(dynamic, "value").collect();
  // @ts-expect-error A dynamic key could replace id.
  other!.id.toFixed();
}
