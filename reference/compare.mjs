import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import assert from "node:assert/strict";
import {
  fromColumns,
  col,
  when,
  readParquet,
  rowNumber,
  lag,
  imageValue,
  encodeImageValue,
  decodeImage,
  readArrow,
  writeArrow,
} from "daft-typescript";
let state = 8675309;
function rand(n) {
  state = (Math.imul(state, 1664525) + 1013904223) >>> 0;
  return Math.floor((state / 2 ** 32) * n);
}
function sample(n, values) {
  return Array.from({ length: n }, () => values[rand(values.length)]);
}
const keys = ["a", "β", "x", "ab", "shop-！", "shop-🚚", null, null];
const cases = Array.from({ length: Number(process.env.CASES ?? 30) }, () => {
  const n = 7 + rand(18),
    m = 5 + rand(8);
  return {
    data: {
      i: Array.from({ length: n }, (_, i) => i),
      k: ["x", ...sample(n - 1, keys)],
      x: [2, ...sample(n - 1, [-5, -1, 0, 2, 3, 5, 7, null, null])],
      y: [3, ...sample(n - 1, [0, 1, 4, 5, 6, null])],
      v: [[1, 2], ...sample(n - 1, [[], [1, 3], [2], [null, 5], null])],
    },
    other: {
      k: ["x", ...sample(m - 1, keys)],
      x: sample(m, [-1, 2, 4, 6, null]),
    },
  };
});
function plans({ data, other }) {
  const d = fromColumns(data),
    r = fromColumns(other),
    x = col("x"),
    y = col("y"),
    v = col("v"),
    k = col("k");
  const window = { partitionBy: "k", orderBy: "i" };
  const vectors = fromColumns({
    a: data.i.map((n, i) => [n + 1, data.x[i] ?? 0]),
    b: data.i.map((n, i) => [data.y[i] ?? 0, n + 1]),
  });
  const times = fromColumns({
    k: other.k,
    t: other.k.map((_, i) => 2 * i),
    value: other.x,
  });
  const leftKeys = d.select("k"),
    rightKeys = r.select("k");
  const out = {
    rolling: d.select(
      "i",
      x
        .sum()
        .over({ ...window, rows: [-1, 1] })
        .alias("total"),
    ),
    union: leftKeys.union(rightKeys),
    union_all: leftKeys.unionAll(rightKeys),
    union_by_name: d.select("k", "x").unionByName(rightKeys),
    union_all_by_name: d.select("k", "x").unionAllByName(rightKeys),
    intersect: leftKeys.intersect(rightKeys),
    intersect_all: leftKeys.intersectAll(rightKeys),
    except_distinct: leftKeys.exceptDistinct(rightKeys),
    except_all: leftKeys.exceptAll(rightKeys),
    vectors: vectors.select(
      col("a").embedding.cosineSimilarity(col("b")).alias("cos"),
      col("a").embedding.dot(col("b")).alias("dot"),
      col("a").embedding.euclideanDistance(col("b")).alias("l2"),
    ),
    window: d.select(
      "i",
      rowNumber().over(window).alias("rn"),
      lag("x").over(window).alias("prev"),
      x.sum().over(window).alias("total"),
    ),
    top: d.sort(["k", "x", "i"], { desc: [true, false, false] }).limit(4),
    membership: d.select(x.isIn([2, null]).alias("maybe")),
    membership_valid: d.select(x.isIn([1, 2]).alias("found")),
    conditional: d.select(when(x.lt(2), y).otherwise(0).alias("n")),
    rounded: d.select(x.mul(0.5).round().alias("x")),
    list_distinct: d.select(v.list.distinct().alias("v")),
    arithmetic: d.select(x.add(y.mul(2)).alias("n"), x.gte(1).alias("p")),
    boolean: d.select(
      x.gt(1).and(y.lt(4)).alias("both"),
      x.gt(1).or(y.lt(4)).alias("either"),
    ),
    where: d.where(x.gt(0).and(y.lte(4))),
    fill: d.select(x.fillNull(0).alias("val"), k.isNull().alias("missing")),
    sort: d.sort(["k", "x", "i"], { desc: [true, false, false] }),
    distinct: d.select("k", "x").distinct(),
    group: d
      .groupBy("k")
      .agg(
        x.sum().alias("sum"),
        x.min().alias("min"),
        x.max().alias("max"),
        x.mean().alias("mean"),
        x.count().alias("count"),
        x.countDistinct().alias("distinct"),
        x.stddev().alias("stddev"),
      ),
    global: d.agg(
      x.sum().alias("x"),
      y.mean().alias("y"),
      x.listAgg().alias("list"),
    ),
    empty: d
      .where(x.gt(100))
      .agg(x.sum().alias("x"), x.count().alias("n"), y.listAgg().alias("v")),
    explode: d.explode("v", { indexColumn: "pos" }),
    lists: d.select(v.list.count().alias("n"), v.list.sum().alias("sum")),
    text: d.select(k.str.upper().alias("u"), k.str.length().alias("len")),
    offset: d.offset(2).limit(3),
    unpivot: d.unpivot(["i"], ["x", "y"]),
  };
  for (const how of ["inner", "left", "right", "outer", "semi", "anti"]) {
    out[how] = d.join(r, { on: "k", how });
  }
  for (const strategy of ["backward", "forward", "nearest"]) {
    out["asof_" + strategy] = d.joinAsof(times, {
      leftOn: "i",
      rightOn: "t",
      by: "k",
      strategy,
    });
  }
  return out;
}
function normalize(rows, ordered) {
  const result = rows.map((r) =>
    Object.fromEntries(
      Object.keys(r)
        .sort()
        .map((k) => [
          k,
          typeof r[k] === "number" ? Math.round(r[k] * 1e10) / 1e10 : r[k],
        ]),
    ),
  );
  return ordered
    ? result
    : result.sort((a, b) =>
        JSON.stringify(a).localeCompare(JSON.stringify(b), "en"),
      );
}
const dir = await mkdtemp(join(tmpdir(), "daft-interop-"));
try {
  const df = fromColumns({
    id: [1, 2, 3],
    label: ["α", "東京", null],
    values: [[1, 2], null, []],
    active: [true, false, null],
  });
  await df.writeParquet(join(dir, "ts.parquet"));
  await writeArrow(df, join(dir, "ts.arrow"));
  const input = imageValue(
    3,
    2,
    Uint8Array.from([
      239, 12, 44, 255, 0, 230, 54, 255, 20, 33, 230, 255, 1, 2, 3, 255, 9, 7,
      5, 255, 254, 0, 1, 255,
    ]),
  );
  const png = encodeImageValue(input);
  await writeFile(join(dir, "colors.png"), png);
  const decoded = decodeImage("data");
  const [image] = await fromColumns({ data: [png] })
    .select(
      decoded.image.width().alias("width"),
      decoded.image.height().alias("height"),
      decoded.image.toTensor().tensor.toList().alias("rgb"),
    )
    .collect();
  const run = spawnSync(
    process.env.PYTHON ?? "python3",
    [fileURLToPath(new URL("oracle.py", import.meta.url))],
    {
      input: JSON.stringify({ cases, dir }),
      encoding: "utf8",
      maxBuffer: 128 * 1024 * 1024,
      env: { ...process.env, DAFT_ANALYTICS_ENABLED: "0" },
    },
  );
  if (run.error) {
    throw run.error;
  }
  if (run.status !== 0) {
    throw new Error(run.stderr);
  }
  const { daft, arrow, results, files, pixels, millis } = JSON.parse(
    run.stdout,
  );
  assert.deepEqual(image, pixels);
  assert.deepEqual(files, await df.collect());
  assert.deepEqual(await readArrow(join(dir, "python.arrow")).collect(), files);
  assert.deepEqual(
    await readParquet(join(dir, "python.parquet")).collect(),
    files,
  );
  for (const file of ["ticks.parquet", "legacy.parquet"]) {
    const columns = await readParquet(join(dir, file), {
      timestamps: "date",
    }).toColumns();
    for (const [unit, expected] of Object.entries(millis)) {
      assert.deepEqual(
        columns[unit].map((date) => date?.getTime() ?? null),
        expected,
        file + " " + unit,
      );
    }
  }
  let count = 0;
  for (const [i, data] of cases.entries()) {
    const all = plans(data);
    assert.deepEqual(Object.keys(all).sort(), Object.keys(results[i]).sort());
    for (const [name, query] of Object.entries(all)) {
      const ordered = [
        "top",
        "vectors",
        "membership",
        "membership_valid",
        "conditional",
        "list_distinct",
        "rounded",
        "arithmetic",
        "boolean",
        "where",
        "fill",
        "sort",
        "global",
        "empty",
        "explode",
        "lists",
        "text",
        "offset",
      ].includes(name);
      const actual = normalize(
          await query.collect({ batchSize: 1 + (i % 7) }),
          ordered,
        ),
        expected = normalize(results[i][name], ordered);
      assert.deepEqual(actual, expected, `case ${i}, ${name}`);
      count++;
    }
  }
  console.log(
    `${count} comparisons passed across ${cases.length} inputs against Daft ${daft}. PNG pixels and dimensions matched. Arrow IPC and Parquet passed in both directions with PyArrow ${arrow}.`,
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
