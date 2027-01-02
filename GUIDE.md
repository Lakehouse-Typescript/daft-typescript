# Daft DataFrames for tables, files and media

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

[Parquet](#scan-parquet-from-object-storage) · [Arrow](#stream-arrow-batches) · [SQL results](#read-sql-results) · [Images](#prepare-image-batches) · [Development](#development)

## Query a table

Use the in-memory sales table to check the filter and aggregation first.
Then try the same expressions on a [Parquet scan](#scan-parquet-from-object-storage)
or [SQL result](#read-sql-results).

```ts
import { col, countRows, fromColumns } from "daft-typescript";

const sales = fromColumns({
  store: ["west", "east", "west", "east"],
  units: [3, 4, 5, 1],
  price: [10, 2, 4, 6],
});

const report = sales
  .filter(col("units").gte(2))
  .withColumn("amount", col("units").mul(col("price")))
  .groupBy("store")
  .agg(col("amount").sum().alias("revenue"), countRows().alias("orders"))
  .sort("revenue", { desc: true });

console.log(report.explain());
console.log(await report.collect());
// [{ store: "west", revenue: 50, orders: 2 }, { store: "east", revenue: 8, orders: 1 }]
```

A transformation returns a new plan. Call `collect()` for row objects, `toColumns()` for column arrays, or `toArrow()` for an Arrow table. Use `for await (const row of report)` for incremental consumption. `cache()` shares the first successful materialization across actions.

TypeScript infers input fields, including typed numeric arrays. Use `sales.col("store").map(name => name.toUpperCase())` for an inferred callback parameter. In a dynamic file scan, use `col<string>("store")` to specify the input type.

For a preview across several sources, give each source the same column names in the same order. Then `concat` and `unionAll` stream batches in order and open the next source when the preview needs more rows.

```ts
import { range } from "daft-typescript";

const preview = range(2).concat(range(2, 1_000_000)).limit(3);
console.log(await preview.toColumns()); // { id: [0, 1, 2] }
```

Use `columnNames()` to inspect the output fields and `countRows()` to count records. Both can skip unused expressions. For example, counting image paths can run before any images are decoded. Keep required side effects in a consumer such as a `for await` loop.

For ordered pages, put the sort before the projection. This example keeps the best 15 candidates and returns five rows. Use `explain()` to see the `Top 15` step.

```ts
const page = range(1_000_000).sort("id", true).select("id").offset(10).limit(5);
console.log(await page.toColumns()); // { id: [999989, 999988, 999987, 999986, 999985] }
```

## Read JSON identifiers

`readJson` and `col("payload").str.json()` keep plain integer tokens outside JavaScript’s safe integer range as `bigint`, including nested values. The numeric keys `9007199254740992` and `9007199254740993` form separate groups. Quoted IDs stay strings. Safe integers, decimals and exponent notation use JavaScript numbers.

Choose `{ largeIntegers: "string" }` for decimal text or `{ largeIntegers: "number" }` for the previous floating-point behavior. Both readers accept the same option. `writeJson` emits bigints as quoted decimal strings. For a consistent text key across exports, cast the ID column to `"string"` before joining. JSON files use UTF-8, with file and line diagnostics for malformed JSON Lines.

## Stream Arrow batches

Pass an IPC file or stream directly to `readArrow` as a path, `Uint8Array` or `ArrayBuffer`. A byte view can cover just one message envelope in a larger buffer. The scan decodes the supplied range on each action, so keep its bytes stable for the lifetime of the frame and any binary values it returns.

```ts
import { fromColumns, readArrow } from "daft-typescript";

const docks = fromColumns({ station: ["Central", "Mühle"], zone: [1, 2] });
const trips = readArrow("trips.arrow").select("trip_id", "station", "note");
const report = trips.join(docks, "station").select("trip_id", "zone");
console.log(await report.collect());
```

The explicit selection gives the join both sets of column names. It reads the requested output fields and the join keys, leaving `note` in the source. Shared keys on full and right joins also carry the values from unmatched right rows.

### Exchange batches with Polars

`fromArrow` accepts an Arrow table, a record batch or a factory that returns a fresh sequence of record batches for each action. Direct selections, aliases and slices share the source buffers. Keep those buffers stable for the lifetime of the frame and its results.

```ts
import { DataFrame, scanArrow } from "polars-typescript";
import { col, fromArrow } from "daft-typescript";

const trips = new DataFrame(
  { id: [null, 9007199254740993n], city: ["Lima", "Oslo"] },
  { schema: { id: "Int64" } },
);
const routes = fromArrow((options) => trips.intoArrowBatches(options))
  .select(col("id").alias("trip_id"), "city")
  .limit(2);

const result = await scanArrow((options) =>
  routes.intoArrowBatches(options),
).collect({ batchSize: 1 });
console.log(result.toObject().trip_id); // [null, 9007199254740993n]
```

The factory receives `batchSize` and `signal`. Yield records with one consistent schema, including a zero-row record for an empty input. A preview can stop after a short record and closes the iterator as soon as it has enough rows.

### Preview an Arrow IPC file

For local IPC files and positioned readers, `readArrow` opens the footer index and fetches selected columns from the record batches a preview needs. Paths and byte views also accept IPC streams, which the reader loads as a complete table.

```ts
import { Operator } from "opendal-typescript";
import { tableFromRows, tableToIPC } from "arrow-typescript";
import { readArrow } from "daft-typescript";

const store = new Operator("memory");
try {
  const orders = tableFromRows([
    { id: 1, amount: 10 },
    { id: 2, amount: 15 },
  ]);
  await store.write("orders.arrow", tableToIPC(orders, "file"));
  const source = await store.openRangeSource("orders.arrow");
  const frame = readArrow(source, { maxConcurrentReads: 2 });
  console.log(await frame.columnNames()); // ["id", "amount"]
  console.log(await frame.select("id").head(1)); // [{ id: 1 }]
} finally {
  await store.close();
}
```

A positioned reader supplies a numeric `size` in bytes and either `readRange(offset, length, signal?)` or `readAt(offset, length, signal?)`. Return exactly `length` bytes as a stable `Uint8Array` or a promise for one. The caller owns the reader and keeps it open across actions. Daft closes local file handles after each action.

Pass `signal` to `readArrow` for the lifetime of the scan or to `collect` for a single action. Use `maxMetadataBytes` for each header or footer, `maxBodyBytes` for each encoded batch and `maxDecodedBytes` for the decoded buffers in a batch.

### Write a stream

Use `intoArrowBatches()` for typed record batches and `toArrowStream()` for a single Apache Arrow IPC stream. Each call starts a fresh execution when the consumer asks for data. The example below sends two orders through Arrow with one row per batch.

```ts
import { fromSource } from "daft-typescript";
import {
  decimal,
  field,
  fixedSizeList,
  readIPCStream,
  schema,
} from "arrow-typescript";

const orders = fromSource(async function* () {
  yield { id: 9007199254740993n, amount: 12345678901234567890n, vec: [1, 0] };
  yield { id: 9007199254740994n, amount: -100n, vec: [0, 1] };
});
const options = {
  batchSize: 1,
  schema: schema([
    field("id", "int64", false),
    field("amount", decimal(20, 4)),
    field("vec", fixedSizeList("float32", 2, false)),
  ]),
};
for await (const batch of readIPCStream(orders.toArrowStream(options))) {
  console.log(batch.get(0)?.id);
}
// 9007199254740993n
// 9007199254740994n
```

Decimal inputs use unscaled bigints, so `-100n` at scale 4 represents `-0.0100`. Timestamp fields take bigint ticks in the declared unit or JavaScript dates. Inferred dates use UTC milliseconds. An explicit IPC schema goes out before the source opens.

For an empty result, `intoArrowBatches()` yields one zero-row batch so a writer can create the destination with the declared fields. `toArrowStream()` emits the schema and the end-of-stream marker.

Arrow inputs carry their declared fields through direct projections, including empty results and columns that start with nulls. For inferred inputs, the first nonempty batch sets the fields. Supply a schema for columns that start with nulls or nested fields that appear later. Daft infers the width of `Float32Array` embeddings. Use `{ embeddings: { vec: 2 } }` with ordinary arrays as an alternative to a full schema.

For a Lance storage adapter, `await createLanceDataset(storage, orders.intoArrowBatches(options))` writes the batches in one dataset version. For a matching table in `doris-typescript`, use `await db.streamLoad("orders", orders.toArrowStream(options), { format: "arrowstream" })`. The Doris HTTP endpoint accepts the same bytes with the `application/vnd.apache.arrow.stream` media type.

Pass the stream directly to an upload. This example uses `opendal-typescript` with an in-memory store.

```ts
import { Operator } from "opendal-typescript";

const store = Operator.fromUri("memory://");
try {
  await store.writeStream("orders.arrows", orders.toArrowStream(options), {
    contentType: "application/vnd.apache.arrow.stream",
  });
  for await (const batch of readIPCStream(
    await store.reader("orders.arrows"),
  )) {
    console.log(batch.numRows);
  }
} finally {
  await store.close();
}
```

For local output, `await orders.writeArrow("orders.arrows", { ...options, format: "stream" })` publishes the stream atomically. The default `"file"` format writes a random-access Arrow IPC file. Both formats support `compression: "lz4"` or `"zstd"` and `dictionaryColumns` for repeated text.

A byte chunk can carry part of a batch. Consumers control the pace of the stream. Breaking from a loop releases the upstream cursor. Pass the same `signal` to the DataFrame action and the upload to cancel them together.

## Stream Parquet to SeaweedFS

Use `toParquetStream` when a destination accepts an async iterable of bytes. The [SeaweedFS example](examples/seaweed-parquet.mjs) uploads one file and reads it back through both Daft and Polars. Run it in a project with local builds of `daft-typescript`, `seaweedfs-typescript` and `polars-typescript`.

```ts
import { fromRows } from "daft-typescript";
import type { SeaweedFS } from "seaweedfs-typescript";

async function upload(client: SeaweedFS, signal: AbortSignal) {
  const frame = fromRows([{ id: 9007199254740993n, city: "Zürich" }]);
  const chunks = frame.toParquetStream({
    schema: [
      { name: "id", type: "long", required: true },
      { name: "city", type: "string" },
    ],
    batchSize: 256,
    batchRows: 4096,
    compression: "snappy",
    signal,
  });
  return client.filer.write("/trips/part.parquet", chunks, { signal });
}
```

The explicit schema also describes an empty result. Set `batchSize` for Daft execution and `batchRows` for the encoder. The encoder retains a batch and the file footer metadata. Pass the same signal to the plan and the upload so cancellation reaches both. Closing the byte stream releases the source cursor.

Use `long` for signed 64-bit IDs held as `bigint`. Use a `list` field for vectors and tensors and a `binary` field for encoded bytes. Local `writeParquet` uses the same encoding with an explicit schema. Omit its schema to infer fields from the full table.

## Scan Parquet from object storage

`readParquet` accepts file paths, globs, byte views, ArrayBuffers and objects with a numeric `size` and a `readRange(offset, length, signal?)` method. Mix them in an array to scan files in order. A range reader lets Daft request the footer and selected columns directly. Each scan shares the header and footer between schema discovery and decoding. A new action reads fresh metadata.

```ts
import { readParquet } from "daft-typescript";
import { Operator } from "opendal-typescript";

const store = Operator.fromUri("s3://warehouse");
try {
  const source = await store.openRangeSource("orders.parquet");
  const orders = readParquet(source).select("id", "amount").limit(10);
  console.log(await orders.collect());
} finally {
  await store.close();
}
```

For this S3 example, add `opendal-typescript` and `@aws-sdk/client-s3` to your project. You can also supply your own range reader. Return exactly the requested bytes and keep the reader open for every action on the lazy frame. Pass a signal to `readParquet` for the scan or to `collect` for a single action.

### Preview a partitioned dataset

Pass an async generator function to `readParquet` to open files on demand. Each action starts a fresh listing. A limit closes the listing once the preview is full, so a later action can still read the complete dataset. Use this inside the preceding `try` block while the store is open, in place of the single-file scan.

```ts
const orders = readParquet(
  async function* (options) {
    const files = await store.lister("orders/", {
      ...options,
      glob: "*.parquet",
    });
    try {
      for await (const entry of files) {
        yield await store.openRangeSource(entry.path(), options);
      }
    } finally {
      await files.close();
    }
  },
  { timestamps: "date" },
);
console.log(await orders.columnNames());
console.log(await orders.limit(3).collect());
```

Run the [in-memory example](examples/partition-preview.mjs) in a project with local builds of `daft-typescript`, `opendal-typescript` and `parquet-typescript`. It writes three two-row files. The preview opens two files and the full scan totals 75 across all three.

```sh
node node_modules/daft-typescript/examples/partition-preview.mjs
```

For a range source, `columnNames()` reads the first file’s header and footer. The default timestamp mode keeps the reader’s integer ticks. For legacy INT96 columns, readers with `int96Units` support use nanosecond ticks and earlier readers use microseconds. Set `int96Unit: "ns"` for exact nanosecond joins or `int96Unit: "us"` for a wider date range. Use `timestamps: "date"` for top-level JavaScript dates. Each timestamp maps to the millisecond containing it, so one microsecond before the Unix epoch becomes `1969-12-31T23:59:59.999Z`.

### Match events by timestamp

Use `joinAsof` to attach the latest quote to each trade. With both Parquet
timestamps in nanoseconds, `5_000n` includes quotes up to five microseconds
old. The join compares the original integer ticks, including events a single
nanosecond apart.

```ts
import { readParquet } from "daft-typescript";

const priced = readParquet("trades.parquet").joinAsof(
  readParquet("quotes.parquet"),
  { on: "at", by: "symbol", strategy: "backward", tolerance: 5_000n },
);
console.log(await priced.limit(10).collect());
```

Use the same unit for both time columns and the inclusive tolerance. With
`bigint` ticks, supply bigints or safe integer numbers. With JavaScript dates,
use a numeric tolerance in milliseconds. Omit the tolerance for unlimited
distance. Each trade keeps its place in the result. The first quote at a
duplicate timestamp wins, and unmatched trades get null quote fields.

## Read SQL results

Pass `await db.query(sql)` to `fromQueryResult` or `DataFrame.fromQueryResult`. DuckDB, Doris and Greptime supply named records. Iceberg SQL and Spark SQL supply positional rows. Both forms preserve the selected column order and the names of empty results.

```ts
import { fromQueryResult } from "daft-typescript";

const orders = fromQueryResult({
  columns: ["id", "store"],
  rows: [{ store: "Oslo", id: 9007199254740993n }],
});
console.log(await orders.select("id").collect()); // [{ id: 9007199254740993n }]
```

Columns can be names or objects with a `name` field. Use unique, nonempty aliases, one value per column and `null` for SQL NULL. The frame takes a snapshot of collected rows and keeps native values such as `bigint` and byte arrays.

For positional results, use a tuple such as
`QueryResult<readonly [bigint, string | null], readonly ["id", "item"]>`.
The same column tuple works with `QueryStream` and `QueryOpener`.
An inline selection or a list declared with `as const` keeps each field's
type. With `select(["id", ...names])`, `id` stays required and the fields
chosen at runtime are optional. Check for `undefined` to distinguish a
missing field from a SQL `null`.

For streaming results, `fromQueryStream` accepts a factory that returns column
names and an async iterable of rows or column batches. Each action opens a fresh cursor. For
example, with a `doris-typescript` database named `db` and a `sales` table,
pass the caller’s abort signal through to the query.

```ts
import { fromQueryStream } from "daft-typescript";

const frame = fromQueryStream((options) => ({
  columns: ["store", "units"],
  rows: db.stream("SELECT store, units FROM sales", [], options),
}));
console.log(await frame.limit(10).collect());
```

The preview closes the cursor after ten rows. Keep the database open until
the last action completes.

With `spark-sql` or `iceberg-sql`, pass the session's batch stream directly.
Daft reads each vector while the batch is current and keeps SQL nulls and
large integers intact.

```ts
import { fromQueryStream } from "daft-typescript";
import { SqlSession } from "spark-sql";

const session = new SqlSession();
const frame = fromQueryStream((options) =>
  session.streamBatches("SELECT CAST(9007199254740993 AS BIGINT) AS id", options),
);
console.log(await frame.collect()); // [{ id: 9007199254740993n }]
```

## Prepare image batches

```ts
import { col, decodeImage, readFiles } from "daft-typescript";

const images = readFiles("photos/**/*.png")
  .withColumn(
    "image",
    decodeImage("file", { onError: "null", maxPixels: 8_000_000 }),
  )
  .dropNull("image")
  .select(
    "path",
    col("image")
      .image.resize(224, 224)
      .image.toTensor({ layout: "CHW", normalize: true })
      .alias("pixels"),
  );

for await (const batch of images.intoBatches({
  batchSize: 8,
  concurrency: 4,
})) {
  console.log(batch.length, batch[0].path);
}
```

Each file starts as a reference. The decode step reads the bytes on demand. A shared expression runs once per batch, and an explicit projection can skip unused decodes. Use smaller execution batches for large images and clips.

[The image example](examples/search.mjs) runs the full pipeline through a tensor model and a Lance nearest-neighbor query. [The document example](examples/documents.mjs) uses a small word-count model. Replace its callback with a batch embedding function that returns one vector for each input.

## Combine SQL and expressions

```ts
import { fromRows, sql } from "daft-typescript";

const items = fromRows([
  { name: "Tea", price: 3 },
  { name: "Coffee", price: 5 },
]);
const expensive = sql(
  "SELECT upper(name) AS label, price FROM items WHERE price > 3 ORDER BY price DESC",
  { items },
);
console.log(await expensive.collect());
// [{ label: "COFFEE", price: 5 }]
```

The SQL entry point builds the same lazy execution plan from a single SELECT and explicitly registered DataFrames. See the [supported SQL clauses and execution details](FEATURES.md).

Use `tenant || ':' || account` to build a text label from strings, numbers, booleans and exact integers. Arithmetic runs first, so `'order-' || id + 1` labels the next order. Two lists join into a list and two binary values join into a byte array. A null operand produces null.

String comparisons, sorting, `MIN` and `MAX` use Unicode code point order, matching binary UTF-8 order for valid text. This keeps the same ranking across SQL and DataFrame operations.

`COALESCE` evaluates each fallback for the rows that still need a value. For example, `COALESCE(label, 'order-' || id)` keeps existing labels and computes the remaining ones from the order ID. `CASE` selects a branch for each row, with null conditions falling through to the next choice. Grouped queries compute their aggregate inputs before selecting a result branch.

SQL keeps integer literals in the JavaScript safe range as `number` and larger magnitudes as `bigint`. Adding, subtracting or multiplying two safe integers promotes a wide result to `bigint`. For example, `9007199254740991 + 2` yields `9007199254740993n`. Arithmetic with a `bigint` and a safe integer uses `bigint` rules, including division toward zero. `ABS` and `ROUND` preserve `bigint` precision.

SQL `SUM` combines safe integers and `bigint` values exactly. A group returns a `bigint` when it includes a `bigint` or its integer total exceeds the safe range. Other safe integer totals stay numbers. This keeps adjacent totals distinct in `HAVING` and `ORDER BY`. For fractional measurements, use JavaScript numbers throughout the group. The DataFrame method `.sum()` continues to take one numeric type per group.

`SQRT` and arithmetic with a fractional operand use floating-point numbers. For `bigint` inputs, SQL checks that converting to a number and back preserves the exact integer. For example, a total of `9007199254740992n` supports both `SQRT(SUM(cents))` and `SUM(cents) * 0.5`. Use integer operands to keep calculations in `bigint` arithmetic for every wide total.

SQL comparisons, `JOIN USING`, `GROUP BY`, `COUNT(DISTINCT ...)`, `SELECT DISTINCT` and `UNION` match numeric keys by exact value. For example, `42` matches `42n`, and `9007199254740992` and `9007199254740993n` remain separate. Groups and distinct rows keep the first input value and its type. DataFrame methods such as `.groupBy()` and `.distinct()` keep separate keys for `42` and `42n`.

SQL `UNION ALL` combines columns by position and takes their names from the first query. Use `UNION` to keep one copy of each complete row. The operators run from left to right, and parentheses group branches. A final `ORDER BY`, `LIMIT` or `OFFSET` applies to the combined result. For example, this query returns the two largest orders across both months.

```sql
SELECT id, amount FROM january
UNION ALL
SELECT order_id, total FROM february
ORDER BY amount DESC NULLS LAST, id
LIMIT 2
```

## Guides

[Image search](examples/search.mjs) · [Document retrieval](examples/documents.mjs) · [Ray workers](examples/ray.mjs)

## Development

| Command                | Work performed                                                                                                            |
| ---------------------- | ------------------------------------------------------------------------------------------------------------------------- |
| `npm test`             | Build, strict consumer types, relational semantics, streaming, local HTTP, file formats, media, inference and Ray workers |
| `npm run test:package` | Pack the library, install it offline in a temporary project, compile a consumer and run image search                      |
| `npm run test:parity`  | Compare 40 queries per generated input with Python Daft, plus PNG tensors, Arrow IPC and Parquet                          |
| `npm run test:plans`   | Compare counts, projections and pages with full results across seven sources, three batch sizes and empty inputs          |
| `npm run test:local`   | Exercise the sibling FFmpeg and ImageMagick TypeScript builds on MP4, FLAC and TIFF                                       |
| `npm run bench`        | Check grouped totals, a projected top ten and a semi join under a 96 MiB V8 old-space limit                               |

The optional reference suite uses Python, Daft, PyArrow, Pillow and NumPy. An isolated environment keeps those tools separate from the Node runtime. The verified reference versions are Daft 0.7.26 and PyArrow 25.0.1.

```sh
python3 -m venv /tmp/daft-reference
/tmp/daft-reference/bin/python -m pip install daft pyarrow pillow numpy
PYTHON=/tmp/daft-reference/bin/python CASES=100 npm run test:parity
```

The reference generator uses a fixed seed. `CASES` defaults to 30. The benchmark accepts `ROWS` and defaults to one million.
