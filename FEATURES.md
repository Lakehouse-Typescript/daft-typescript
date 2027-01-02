# Feature guide

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

[Rows, expressions and types](#rows-expressions-and-types) · [Relational operations](#relational-operations) · [Execution and memory](#execution-and-memory) · [Files and storage](#files-and-storage) · [Media and models](#media-and-models) · [SQL](#sql)

[Daft TypeScript](README.md) runs a local, lazy DataFrame plan. Its API uses camelCase with selected Python aliases such as `from_pydict`, `with_column`, `groupby`, `to_pylist` and `read_parquet`. Import functions individually or use the `functions` namespace.

## Rows, expressions and types

| Task              | API                                                                                                                                            |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| Start from memory | `fromRows`, `fromColumns`, `fromArrow`, `range`                                                                                                |
| Supply a source   | `fromSource(ctx => iterable, columns)` accepts synchronous and asynchronous iterables. A source factory gives each execution a fresh iterator. |
| Project columns   | `select`, `withColumn`, `withColumns`, `rename`, `exclude`, `drop`                                                                             |
| Inspect a plan    | `explain`, `columnNames`, `schema`, `describe`, `summarize`, `head`, `show`                                                                    |
| Consume results   | `collect`, `iterRows`, `intoBatches`, `toColumns`, `toArrow`, `intoArrowBatches`, `toArrowStream`, `toParquetStream`, `countRows`              |
| Reuse results     | `cache` shares an in-flight execution and retries on error.                                                                    |

Use strings as column names in selections and grouping keys. Expression operands use ordinary JavaScript values as literals. Write `col("price").mul(col("units"))` to combine columns and `col("price").mul(2)` to scale a column. `lit(value)` constructs a literal expression. `withColumns` evaluates each field against the input frame. Chain two calls when the second expression depends on a newly created column.

Omitted row fields and `undefined` become `null`. A predicate keeps rows that evaluate to true. Comparisons propagate nulls, `eqNullSafe` matches two nulls, and `and` and `or` use three-valued logic. `when(condition, value).otherwise(fallback)` returns null for a null condition. SQL CASE evaluates a null condition as a fallthrough. `isNull`, `notNull`, `fillNull`, `coalesce`, `isNaN`, `fillNaN`, `dropNull` and `dropNaN` handle missing or floating-point values.

`coalesce`, `fillNull`, `fillNaN` and `when` evaluate row callbacks and casts only where their results are needed. For example, `col("price").fillNull(col("backup").cast("int"))` parses the backup price when the primary price is null. Window expressions keep their full partitions when used inside a branch.

| Expression family | Examples                                                                                                                                                                |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Numbers           | `add`, `sub`, `mul`, `div`, `tryDivide`, `mod`, `pow`, `sqrt`, `abs`, `round`, `floor`, `ceil`, `clip`, `log`, `exp`                                                    |
| Predicates        | `eq`, `ne`, `lt`, `lte`, `gt`, `gte`, `between`, `isIn`, `and`, `or`, `not`                                                                                             |
| Text              | `.str.lower()`, `upper`, `strip`, `length`, `lengthBytes`, `normalize`, `contains`, `startsWith`, `endsWith`, `match`, `replace`, `extract`, `split`, `slice`, `json`   |
| Nested data       | `struct`, `makeList`, `get`, `.list.length()`, `count`, `get`, `contains`, `distinct`, `sort`, `slice`, `flatten`, `join`, `map`, `filter`, `sum`, `min`, `max`, `mean` |
| UTC time          | `.dt.year()`, `month`, `day`, `dayOfWeek`, `hour`, `minute`, `second`, `date`, `epochMs`                                                                                |
| Conversion        | `cast` validates a conversion. `tryCast` produces null for failed conversions. JavaScript numbers use double precision, and `bigint` preserves wide integers.           |

## Relational operations

`sort` accepts one or more keys with scalar or per-key `desc` and `nullsFirst` settings. Ascending order places nulls last and descending order places them first by default. Ties preserve input order. `distinct` retains the first occurrence. `sample(fraction, seed)` provides repeatable Bernoulli sampling. `offset` and `limit` slice a result.

Sorting, ranking, comparisons and extrema share the same value order. Lists and numeric typed arrays compare element by element, so `[] < [2] < [2, 3] < [10]`. Binary values (`Uint8Array` and `Buffer`) compare by unsigned byte. Tensors compare by dimension count, then by nested values. Structs compare field names in UTF-8 order and each field's value in turn. In ascending order, nested numbers come before NaN, followed by null.

`groupBy(...keys).agg(...expressions)` and `agg(...expressions)` accept named reductions. Use `countRows()` for the full row count and `col("x").count()` for valid values. Grouped `count()` counts valid values in each non-key column. Other reductions include sum, product, min, max, mean, median, percentile, sample variance and standard deviation, distinct count, first and last, list and set collection, and custom `aggregate` callbacks. Lists preserve nulls and order. Sets retain distinct valid values. `stddev(ddof)` and `variance(ddof)` use a default correction of one.

Numeric sums and means carry rounding remainders across batches. For example, `[1e16, 1, -1e16]` yields a sum of `1` and a mean of `1 / 3`. Variance and standard deviation use centered, scaled values. These reductions keep bounded state per group and use the same calculations in SQL and running windows.

```ts
import { col, fromRows, lag, rowNumber } from "daft-typescript";

const readings = fromRows([
  { meter: "a", t: 1, value: 4 },
  { meter: "a", t: 2, value: 6 },
]);
const w = { partitionBy: "meter", orderBy: "t" };
const history = readings.withColumns({
  sequence: rowNumber().over(w),
  previous: lag("value").over(w),
  running: col("value")
    .sum()
    .over({ ...w, rows: [null, 0] }),
});
console.log(await history.collect());
```

Window bounds are inclusive offsets from the current row. A null bound extends to the corresponding partition edge. The default frame covers the whole partition. `rank`, `denseRank` and `lead` also accept `.over(w)`. Output rows keep their original order. Overlapping frames reuse input values, including results from a shared callback. If you pass a window expression to `lag` or `lead`, the inner expression keeps its own partitioning and order. For a three-row moving sum, use `col("value").sum().over({ ...w, rows: [-1, 1] })`.

After ordering a partition, moving `sum`, `mean`, `count`, `countRows` and `countDistinct` add and remove rows as the frame advances. Sums and means retain rounding remainders and track infinities and `NaN` only while they are in the frame. Moving `min` and `max` keep a queue of candidates for scalar values, dates and binary data. Each row enters and leaves the frame at most once, even for wide frames. Extrema over nested values still use the standard per-frame comparison order.

Moving `first()` and `last()` read the frame edges directly, including nulls. `anyValue()` tracks the first non-null value. `aggregate("boolAnd", "flag")` and `aggregate("boolOr", "flag")` count true and false values as rows enter and leave. All five return null for empty frames and frames containing only nulls.

Moving `setAgg()` computes a key once per non-null input row and returns a fresh array per frame. The first occurrence of each key in the frame determines its position. The last occurrence supplies its value. For example, sliding from `[1, 2, 1]` to `[2, 1, 3]` changes the result from `[1, 2]` to `[2, 1, 3]`.

For the 95th percentile of the latest 100 readings per meter, use `col("value").percentile(0.95).over({ ...w, rows: [-99, 0] })`. Moving medians and percentiles reuse sorted blocks as the frame advances. They ignore nulls, return null for an empty frame and use the same interpolation as a standalone aggregate.

`distinct` and `dropDuplicates` keep the first input row for each key. For example, `readings.distinct("meter", lag("value").over(w))` keeps the first reading for each meter and previous value. Window and aggregate keys use the full input across batch boundaries. Ordinary column keys stream one batch at a time.

| Combination                                        | Semantics                                                                                                                                                                                                                                         |
| -------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `join(right, { on, how })`                         | Inner, left, right, outer, semi, anti and cross joins. Use `leftOn` and `rightOn` for different key names. Shared keys coalesce. Conflicting right fields use `right.` or a supplied prefix or suffix. `nullEqualsNull` opts into matching nulls. |
| `joinAsof(right, { on, by, strategy, tolerance })` | Match numbers, dates or [bigint ticks](GUIDE.md#match-events-by-timestamp) within each group. Backward picks the latest time at or before the event, forward picks the earliest at or after it, and nearest favors the later time on ties.        |
| `concat`, `unionAll`, `union`                      | Concatenate like-named fields in the same order, with distinct output for union. `unionByName` and `unionAllByName` align names and fill gaps with nulls.                                                                                         |
| `intersect`, `exceptDistinct`                      | Set intersection and difference. `intersectAll` and `exceptAll` preserve multiplicities.                                                                                                                                                          |
| `explode`                                          | Expand one list or several equally sized lists. Empty and null lists yield a null row by default. Options include `indexColumn` and `ignoreEmptyAndNull`.                                                                                         |
| `pivot`, `unpivot`                                 | Aggregate values into named fields or turn fields into variable and value columns.                                                                                                                                                                |

A join combines two key columns when both keys directly reference the same column name. An alias such as `col("id").alias("label")` still combines the two `id` columns and keeps both labels. With a computed key such as `col("id").abs()`, a match can pair `-2` with `2`, so the result keeps both `id` and `right.id`.

### Pivot values into columns

`pivot` uses the same keys as `groupBy`. For example, a missing channel and the text `"null"` each get their own total. Use aliases for stable report columns.

```ts
const totals = orders.pivot("shop", "channel", "cents", "sum", [
  { value: null, name: "missing" },
  { value: "null", name: "literal" },
  "web",
]);
```

A string such as `"web"` selects a value by its unique text label. Use `{ value, name }` when several values share that label. Each group gets `null` for an absent value. Omit the last argument to discover columns in input order. Generated names reserve group fields and existing labels, adding `_1`, `_2` and so on for collisions. An empty label uses `empty`.

## Execution and memory

The execution defaults are 256 rows per batch and eight concurrent callbacks per scalar expression. Pass `{ batchSize, concurrency, signal }` to `collect`, `intoBatches` or `iterRows`. An AbortSignal reaches sources, downloads, user functions and Ray task cancellation.

- Row projections, filters, limits and explosions consume batches. Column selection can prune unused work and push projected fields into Arrow, Parquet and Lance scans. `countRows()` requests only the fields needed to determine the row count.
- `columnNames()` uses declared fields or asks the source for its schema. A batch mapper can supply `columns` for immediate discovery. With inferred fields, Daft reads through the first nonempty batch of mapped rows.
- Boolean `and` and `or` evaluate the right operand for rows that still need it. A null left operand follows three-valued logic. Window expressions use their full partitions.
- Direct sums, counts, means, extrema, products, variance and standard deviation keep running state per group. Exact distinct sets and list collection retain their values. Direct medians and percentiles read batches and retain the non-null numbers for each group. `percentile(0)` and `percentile(1)` keep just the minimum or maximum. Custom aggregate callbacks receive a materialized group.
- Unions read batches in input order. A by-name union discovers each unknown schema from its first batch. Distinct unions track emitted keys. Intersections and differences count right-side keys and stream the left side. `exceptDistinct` also tracks emitted keys.
- `schema({ batchSize, concurrency, signal })` and `describe()` infer fields a batch at a time. `summarize()` also tracks distinct scalar keys for exact counts.
- Hash and as-of joins index the right input in batches. Semi and anti joins keep only distinct matching keys. Pivots scan once and keep a reducer for each observed group and selected value.
- When all sort keys are row expressions or literals, full and limited sorts evaluate the keys in the same input batches. This keeps the order consistent for keys built with `mapBatches`. With a row projection, `sort(...).select(...).offset(m).limit(k)` retains up to `m + k` candidates in a bounded heap. Sorts with window or aggregate keys evaluate those keys over the full input.
- Full sorting, windows, `toArrow()`, Arrow file writes and inferred Parquet writes materialize their inputs.
- `map` supports asynchronous one-to-one transformations. Expression `mapBatches` returns one result per eligible value. DataFrame `mapBatches` accepts a different output row count. Set `columns` for an explicit output schema. `udf` and `batchUdf` turn reusable functions into expression builders.
- Concurrent DataFrame batch callbacks receive an `AbortSignal` as their second argument. Forward it to cancellable work. When a preview finishes early or a batch fails, Daft signals pending callbacks and waits for their cleanup.
- Expressions skip null inputs by default. Set `skipNulls: false` to pass them to a callback. TypeScript includes `null` in each callback input when this option is false or can vary at runtime. For example, `price.map(n => n?.toFixed(2) ?? "missing", { skipNulls: false })` formats both cases. `onError: "null"` isolates row failures for scalar calls and batch failures for batch calls.
- `rayBatches(runtime, task)` sends batches to a registered Ray TypeScript worker module. The calling application owns the runtime. See [the worker example](examples/ray.mjs).

## Files and storage

Local readers accept individual paths, ordered path lists and globs. `file:` URLs are supported by the file helpers. File references and HTTP(S) downloads use a 128 MiB default byte cap and a 30-second timeout. Supply trusted paths and URLs. Applications can validate allowed locations before opening references.

| Format  | Reading and writing                                                                                                                                                                                                                                                                                                                                                                                              |
| ------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Files   | `fromGlobPath` lists names, sizes and kinds. `readFiles` produces path and deferred file columns. `readBlobFiles` loads bytes. `readText` returns lines or whole files.                                                                                                                                                                                                                                          |
| CSV     | `readCsv` handles quoting, multiline values, headers, custom delimiters, null markers and optional scalar inference. `writeCsv` writes batches with an optional header.                                                                                                                                                                                                                                          |
| JSON    | `readJson` and `writeJson` default to JSON Lines. Use `format: "array"` for arrays. JSON Lines infers fields from 100 rows by default. Supply `inferRows` or `columns` to control discovery. [Large integers](GUIDE.md#read-json-identifiers) read as bigints and write as strings. Bytes use base64.                                                                                                            |
| Arrow   | `fromArrow`, `toArrow`, `readArrow` and `writeArrow` exchange record batches, tables and IPC files. [Open a batch factory](GUIDE.md#exchange-batches-with-polars) for a lazy scan. [Preview remote files](GUIDE.md#preview-an-arrow-ipc-file) with a range reader. [Stream batches](GUIDE.md#stream-arrow-batches) with `intoArrowBatches` or IPC bytes with `toArrowStream`. Dates default to UTC milliseconds. |
| Parquet | `readParquet` accepts byte ranges, paths and lazy file listings with projection, filters and read limits. Timestamps retain ticks by default. Use `timestamps: "date"` for top-level Date values at millisecond resolution. `writeParquet` infers a schema or uses supplied fields. [Stream a file](GUIDE.md#stream-parquet-to-seaweedfs) with `toParquetStream` and an explicit schema.                         |
| Lance   | `writeLance` creates, appends or resumes a local dataset. Float32Array embeddings become fixed-size lists. Use `embeddings: { vec: 3 }` for ordinary number arrays. `readLance` scans fields or runs nearest-neighbor search by L2, cosine or dot product.                                                                                                                                                       |

CSV, JSON, IPC and Parquet writes stage a temporary file alongside the destination. New paths are the default. Set `overwrite: true` for atomic replacement after a successful write. Encode large media to bytes or project features before persistence.

CSV scans use the first available header across empty files. They validate UTF-8 and accept UTF-16LE with a byte order mark. A one-column CSV uses `""` for an empty field so null rows survive a round trip. Use `nullValues: []` to read empty fields as strings. CSV and JSON writers accept `batchSize`. JSON encodes both Node buffers and `Uint8Array` views as base64, including values inside lists and structs.

### Resume a Lance write

```ts
import { fromRows } from "daft-typescript";

const items = fromRows([
  { id: "red", vec: new Float32Array([1, 0]) },
  { id: "blue", vec: new Float32Array([0, 1]) },
]);
const options = { mode: "resume", key: "id", batchSize: 1024 } as const;
await items.writeLance("colors.lance", options);
const snapshot = await items.writeLance("colors.lance", options);
console.log(snapshot.numRows); // 2n
```

The default `create` mode starts a new dataset. Choose `append` for fresh rows in an
existing dataset. Both publish one version per nonempty batch. The first batch
sets the Arrow schema. Supply `schema` for empty inputs or optional fields with
values that first appear in later batches. Each successful batch stays visible after interruption.

In `resume` mode, supply a stable string, bigint or safe integer key. The writer
creates the dataset on first use. It checks each batch against the stored key
column and keeps the first row for each ID. Only the current batch's keys need
to stay in memory. Replaying a source runs its upstream transformations again.
A concurrent commit can cause a version conflict. Retry the same input with
`resume` to continue from the latest snapshot.

## Media and models

| Value     | Native pipeline                                                                                                                                                                                                                                       |
| --------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Image     | Decode PNG and JPEG to packed RGBA8. Crop, resize with bilinear or nearest sampling, grayscale, calculate a 64-bit difference hash, encode PNG or JPEG, and convert to HWC or CHW tensors with 1, 3 or 4 channels.                                    |
| Audio     | Decode PCM and float WAV to interleaved Float64 samples. Inspect metadata and RMS, trim, mix down, resample with linear interpolation and encode PCM16 WAV.                                                                                           |
| Video     | Decode animated GIF frames with disposal and timing. Sample every nth frame, select a time interval, and retain source indices and timestamps.                                                                                                        |
| Document  | Decode text, Markdown, HTML and PDF. Extract text and pages, or split Unicode text into overlapping chunks. Strings are document content. Use a FileRef or bytes for files.                                                                           |
| Tensor    | Use PyTorch TypeScript for shape changes, stacking and gradient-free batched inference. `tensor.infer` accepts a function or a model with `forward`. Set inference mode on a trained model before use.                                                |
| Embedding | Supply a batch callback to `embedText` or `embedImage`. Validate dimensions and finite values, normalize and compare by dot product, cosine similarity, cosine distance, Euclidean distance or Manhattan distance. Zero-norm cosine results are null. |

The optional codec argument accepts the installed TypeScript modules directly. The [local adapter suite](reference/media.mjs) exercises MP4 I-PCM video, FLAC samples and TIFF images. Format coverage follows each codec's supported profiles.

```ts
import * as ffmpeg from "ffmpeg-typescript";
import * as magick from "imagemagick-typescript";
import { decodeAudio, decodeImage, decodeVideo } from "daft-typescript";

const audio = decodeAudio("flac", { codec: ffmpeg }).audio.metadata();
const still = decodeImage("tiff", { codec: magick }).image.resize(96, 96);
const frames = decodeVideo("mp4", { codec: ffmpeg }).video.frames({
  every: 5,
  timestamps: true,
});
```

Images default to 16,777,216 pixels, audio to 32 million interleaved samples, and video to 1,000 frames and 48 million total pixels. Built-in readers check dimensions or sample counts before allocating decoded buffers. Optional codecs apply their own decode budgets, followed by checks on returned media. Video decoding holds the full clip in memory. Use short clips and adjust batch sizes to the available memory.

## SQL

`sql(text, tables)` accepts SELECT statements over explicitly registered tables. Supported constructs include unqualified fields, aliases, arithmetic, comparisons, boolean logic, null checks, BETWEEN, CASE, common scalar and aggregate functions, JOIN USING, CROSS JOIN, WHERE, GROUP BY columns, HAVING, DISTINCT, ORDER BY, LIMIT, OFFSET, UNION and UNION ALL. Use `sqlExpr` for an individual expression. The parser builds a syntax tree and the planner resolves each operation to DataFrame expressions.

Use `WHERE id IN (7, 9007199254740993)` for exact integer matches or `WHERE status NOT IN ('draft', 'void')` for exclusions. Lists accept scalar expressions such as `id IN (owner, delegate)`. A match takes precedence over a null in the list. A null input or an unmatched list containing null yields SQL `NULL` for both operators.

Rank groups by an output name, a one-based column position or an aggregate expression. Use `HAVING` after `GROUP BY` to keep groups that meet a threshold. Here each store needs at least two sales, and the result shows the three highest totals.

```sql
SELECT store, SUM(amount) AS revenue
FROM sales
GROUP BY store
HAVING COUNT(*) >= 2
ORDER BY revenue DESC NULLS LAST, store
LIMIT 3
```

For this query, `ORDER BY 2` and `ORDER BY SUM(amount)` select the same sort key as `ORDER BY revenue`. Positions follow the output column order after expanding `*`. Aggregates used only for filtering or sorting stay out of the result.

`ORDER BY` uses the selected column names, including defaults such as `count` for `COUNT(*)` and `amount` for `SUM(amount)`. When an output name also names a grouping column, `ORDER BY` uses the output and `HAVING` uses the grouping column. Aggregate arguments always refer to input columns.
