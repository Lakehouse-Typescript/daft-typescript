import assert from "node:assert/strict";
import {
  col,
  lit,
  fromColumns,
  fromSource,
  fromRows,
  readArrow,
  range,
  rowNumber,
  readParquet,
  sql,
} from "daft-typescript";
import { tableFromRows, tableToIPC } from "arrow-typescript";
import { writeParquet } from "parquet-typescript";

const data = Array.from({ length: 11 }, (_, i) => ({
  id: i,
  k: i % 4 === 0 ? null : i % 3,
  v: 40 - i * 2,
}));
const columns = Object.fromEntries(
  ["id", "k", "v"].map((n) => [n, data.map((r) => r[n])]),
);
const arrow = tableFromRows(data);
const bytes = tableToIPC(arrow, "file");
const parquet = writeParquet(
  Object.keys(columns).map((name) => ({ name, type: "int" })),
  data,
);
const inputs = {
  columns: fromColumns(columns),
  rows: fromRows(data),
  dynamic: fromSource(function* () {
    yield* data;
  }),
  arrow: readArrow(bytes),
  ipcStream: readArrow(tableToIPC(arrow, "stream")),
  ranges: readArrow({
    size: bytes.length,
    readRange: (offset, length) => bytes.subarray(offset, offset + length),
  }),
  parquet: readParquet(parquet),
};
const lookup = fromRows([
  { k: null, label: "n" },
  { k: 1, label: "b" },
  { k: 1, label: "a" },
  { k: 2, label: "c" },
  { k: 4, label: "d" },
]);

const queries = {
  identity: (q) => q,
  slice: (q) => q.limit(9).offset(1).limit(6),
  extend: (q) => q.withColumns({ w: col("id").mul(2), k: col("v").add(2) }),
  rename: (q) => q.rename({ k: "key", v: "k" }).drop("k"),
  sorted: (q) =>
    q.sort("k", true).select("id", "v").rename({ v: "amount" }).offset(1),
  window: (q) =>
    q
      .sort("k")
      .withColumn(
        "rank",
        rowNumber().over({ partitionBy: "k", orderBy: "id" }),
      ),
  filter: (q) => q.filter(col("k").eq(1).or(col("v").lt(27))).sort("id", true),
  aggregate: (q) => q.groupBy("k").agg(col("id").sum(), col("v").mean()),
  custom: (q) =>
    q.groupBy("k").agg(
      col("id").sum(),
      col("v").aggregate((vals) => vals.length),
    ),
  total: (q) => q.agg(col("id").sum(), col("v").mean()),
  mixed: (q) =>
    q.agg(
      col("id").sum(),
      col("v").aggregate((vals) => vals.length),
    ),
  implicitSum: (q) => q.groupBy("k").sum(),
  distinct: (q) => q.distinct("k"),
  distinctValues: (q) => q.select("k").distinct(),
  unpivot: (q) => q.unpivot(["k"], ["v", "id"]),
  pivot: (q) => q.pivot("id", "k", "v", "sum"),
  explode: (q) =>
    q
      .withColumn(
        "items",
        col("k").map((v) => (v === 1 ? [1, 2] : [3])),
      )
      .explode("items", { indexColumn: "seq" }),
  union: (q) => q.unionAll(q),
  unionName: (q) => q.unionAllByName(q.rename({ k: "other" })),
  distinctUnion: (q) => q.unionByName(q.rename({ k: "other" })),
  difference: (q) => q.exceptAll(q.limit(5)),
  intersection: (q) => q.intersect(q.offset(2)),
  asof: (q) =>
    q.joinAsof(range(10).withColumn("label", col("id").mod(4)), { on: "id" }),
  fullJoin: (q) =>
    q.join(lookup, { on: "k", how: "full", nullEqualsNull: true }),
  lookupJoin: (q) => lookup.join(q, { on: "k", how: "left" }),
  semi: (q) => q.join(lookup, { on: "k", how: "semi", nullEqualsNull: true }),
  anti: (q) => q.join(lookup, { on: "k", how: "anti", nullEqualsNull: true }),
  sqlGroup: (q) =>
    sql(
      "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM t GROUP BY k ORDER BY total DESC",
      { t: q },
    ),
  sqlUnion: (q) =>
    sql("SELECT * FROM a UNION ALL SELECT * FROM b LIMIT 9", {
      a: q.limit(3),
      b: q,
    }),
  cache: (q) => q.cache(),
  sample: (q) => q.sample(0.6, 123),
};

// A full collection supplies the expected values. The same query must return
// those values when fields, pages or just the row count are requested.
let checks = 0;
function check(actual, expected) {
  assert.deepEqual(actual, expected);
  checks++;
}

async function compare(frame, names, rows, batchSize) {
  const options = { batchSize };
  check(await frame.collect(options), rows);
  check(await frame.countRows(options), rows.length);
  check(await frame.offset(2).limit(3).collect(options), rows.slice(2, 5));
  check(
    await frame.select(lit(1).alias("one")).collect(options),
    rows.map(() => ({ one: 1 })),
  );
  for (const field of names) {
    const selected = frame.select(field);
    const values = rows.map((row) => ({ [field]: row[field] }));
    check(await selected.collect(options), values);
    check(
      await selected.offset(1).limit(4).collect(options),
      values.slice(1, 5),
    );
  }
}

for (const [name, build] of Object.entries(queries)) {
  for (const empty of [false, true]) {
    const query = (input) =>
      build(empty ? input.filter(col("id").lt(0)) : input);
    const reference = query(inputs.rows);
    const rows = await reference.collect();
    const names = await reference.columnNames();
    if (rows.length) {
      // JavaScript enumerates integer property names first, including pivot labels.
      assert.deepEqual(new Set(names), new Set(Object.keys(rows[0])));
    }
    for (const [source, input] of Object.entries(inputs)) {
      const frame = query(input);
      check(await frame.columnNames(), names);
      for (const size of [1, 3, 17]) {
        try {
          await compare(frame, names, rows, size);
        } catch (cause) {
          throw new Error(
            `${name} on ${source}, batch size ${size}, empty ${empty}\n${frame.explain()}`,
            { cause },
          );
        }
      }
    }
  }
}
console.log(
  `${checks} checks passed across ${Object.keys(queries).length} queries and ${Object.keys(inputs).length} sources.`,
);
