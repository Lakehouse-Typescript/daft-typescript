import test from "node:test";
import assert from "node:assert/strict";
import {
  DataFrame,
  from_pydict,
  from_pylist,
  col,
  lit,
  when,
  sql,
  sqlExpr,
  functions as f,
  range,
  concat,
  aggregate,
} from "daft-typescript";
test("numeric transforms, non-finite inputs, safe division and half-away rounding", async () => {
  const x = col("x"),
    df = DataFrame.fromRows([
      { x: -1.5 },
      { x: 1.5 },
      { x: NaN },
      { x: Infinity },
      { x: null },
    ]);
  assert.deepEqual(await df.select(x.round()).toPyDict(), {
    x: [-2, 2, NaN, Infinity, null],
  });
  assert.deepEqual(
    await df.dropNaN("x").dropNull("x").select(x.clip(-1, 1)).toColumns(),
    { x: [-1, 1, 1] },
  );
  assert.throws(() => x.clip(2, 0), /bounds/);
  assert.throws(() => x.round(1.5), /decimal places/);
  assert.deepEqual(await df.select(x.isNaN()).toColumns(), {
    x: [false, false, true, false, null],
  });
  const [r] = await df
    .limit(1)
    .select(
      x.floor().alias("floor"),
      x.ceil().alias("ceil"),
      x.abs().pow(2).sqrt().alias("root"),
      x.sub(0.5).add(3).log().exp().alias("one"),
      x.tryDivide(0).alias("missing"),
      x.fillNaN(5).alias("n"),
    )
    .collect();
  assert.deepEqual(r, {
    floor: -2,
    ceil: -1,
    root: 1.5,
    one: 1,
    missing: null,
    n: -1.5,
  });
  const big = DataFrame.fromColumns({ x: [9007199254740993n, 2n, null] });
  assert.deepEqual(
    await big
      .select(x.add(2n).sub(2n).mul(2n).div(2n).mod(10n).pow(2n))
      .toColumns(),
    { x: [9n, 4n, null] },
  );
  assert.deepEqual(
    await big
      .agg(x.sum(), x.product().alias("product"))
      .collect({ batchSize: 1 }),
    [{ x: 9007199254740995n, product: 18014398509481986n }],
  );
  await assert.rejects(big.select(x.add(1)).collect(), /Expected a number/);
});
test("aggregate state remains correct when every row forms its own input batch", async () => {
  const df = from_pydict({
    n: [null, 2, 4, 2, null],
    flag: [null, true, false, true, null],
  });
  const n = col("n");
  const out = await df
    .agg(
      f.min(n).alias("lo"),
      f.max(n).alias("hi"),
      f.mean(n).alias("mean"),
      f.median(n).alias("median"),
      f.product(n).alias("product"),
      f.sum(n).alias("total"),
      f.count(n).alias("count"),
      f.countDistinct(n).alias("d"),
      f.listAgg(n).alias("list"),
      n.setAgg().alias("set"),
      n.first().alias("first"),
      n.last().alias("last"),
      n.anyValue().alias("any"),
      aggregate("boolAnd", "flag").alias("and"),
      aggregate("boolOr", "flag").alias("or"),
      n.variance(0).alias("variance"),
      f.stddev(n).alias("sd"),
    )
    .collect({ batchSize: 1 });
  const [{ variance, sd, ...rest }] = out;
  assert.ok(Math.abs(variance - 8 / 9) < 1e-12);
  assert.ok(Math.abs(sd - Math.sqrt(4 / 3)) < 1e-12);
  assert.deepEqual(rest, {
    lo: 2,
    hi: 4,
    mean: 8 / 3,
    median: 2,
    product: 16,
    total: 8,
    count: 3,
    d: 2,
    list: [null, 2, 4, 2, null],
    set: [2, 4],
    first: null,
    last: null,
    any: 2,
    and: false,
    or: true,
  });
  assert.deepEqual(await df.limit(1).agg(n.stddev()).collect(), [{ n: null }]);
});
test("casts and string functions handle Unicode, malformed values and byte lengths", async () => {
  const s = col("s");
  const data = from_pylist([{ s: "e\u0301/猫.21" }]);
  const t = s.str.normalize();
  const [r] = await data
    .select(
      t.str.startsWith("é").and(t.str.endsWith(".21")).alias("both"),
      t.str.contains("猫").alias("cat"),
      t.str.match(/\d+$/).alias("number"),
      t.str
        .extract(/(\d+)$/, 1)
        .cast("int32")
        .alias("id"),
      t.str.replace(".", " ").str.split("/").alias("parts"),
      t.str.slice(0, 1).str.lengthBytes().alias("bytes"),
      f.lower(f.upper(t)).alias("roundtrip"),
      f.length(t).alias("n"),
      t.cast("binary").cast("utf8").alias("text"),
      lit('{"a":2}').str.json().get("a").alias("v"),
    )
    .collect();
  assert.deepEqual(r, {
    both: true,
    cat: true,
    number: true,
    id: 21,
    parts: ["é", "猫 21"],
    bytes: 2,
    roundtrip: "é/猫.21",
    n: 6,
    text: "é/猫.21",
    v: 2,
  });
  assert.deepEqual(
    await from_pydict({ s: ["true", "false", "10", "", null] })
      .select(s.tryCast("boolean").alias("b"), s.tryCast("float32").alias("f"))
      .to_pydict(),
    { b: [true, false, null, null, null], f: [null, null, 10, null, null] },
  );
  assert.deepEqual(
    await data
      .select(lit("9007199254740993").cast("bigint").alias("v"))
      .toArray(),
    [{ v: 9007199254740993n }],
  );
});
test("JSON-style lists and record helpers preserve order and nullable values", async () => {
  const df = fromRowsWithList(),
    a = col("a");
  const [r] = await df
    .select(
      a.list.get(-1).alias("tail"),
      a.list.contains(2).alias("two"),
      a.list.join(":").alias("joined"),
      a.list.slice(0, 2).list.sort().alias("first"),
      a.list
        .filter((x) => x != null)
        .list.map((x) => x + 1)
        .alias("next"),
      a.list.length().alias("len"),
      a.list.min().alias("min"),
      a.list.max().alias("max"),
      a.list.mean().alias("avg"),
      f
        .makeList(a, lit([5]))
        .list.flatten()
        .alias("v"),
    )
    .collect();
  assert.deepEqual(r, {
    tail: 1,
    two: true,
    joined: "3:2::1",
    first: [2, 3],
    next: [4, 3, 2],
    len: 4,
    min: 1,
    max: 3,
    avg: 2,
    v: [3, 2, null, 1, 5],
  });
  function fromRowsWithList() {
    return from_pylist([{ a: [3, 2, null, 1] }]);
  }
});
test("null membership and conditional results match Daft, while SQL CASE falls through", async () => {
  const df = from_pydict({ x: [null, 2, 3] });
  const x = col("x");
  assert.deepEqual(
    await df
      .select(
        x.isIn([null, 2]).alias("included"),
        x.isIn([]).alias("empty"),
        x.eqNullSafe(null).alias("missing"),
        when(x.gt(2), "yes").otherwise("no").alias("choice"),
        sqlExpr("case when x > 2 then 'yes' else 'no' end as sql_choice"),
      )
      .toColumns(),
    {
      included: [null, true, null],
      empty: [false, false, false],
      missing: [true, false, false],
      choice: [null, "no", "yes"],
      sql_choice: ["no", "no", "yes"],
    },
  );
});
test("SQL functions, arithmetic, unions and safe rejection of unsupported syntax", async () => {
  const s = from_pylist([
    { x: 1, k: " Tea ", b: true },
    { x: 3, k: "jam", b: false },
    { x: 5, k: "jam", b: null },
  ]);
  const [r] = await sql(
    "select min(x) as lo,max(x) as hi,avg(x) as avg,median(x) as med,stddev(x) as sd,array_agg(x) as items,count(distinct k) as n from s",
    { s },
  ).collect();
  assert.deepEqual(r, {
    lo: 1,
    hi: 5,
    avg: 3,
    med: 3,
    sd: 2,
    items: [1, 3, 5],
    n: 2,
  });
  const rows = await sql(
    "select lower(trim(k)) as k, length(k) as n, sqrt(abs(-x)) as root, round((x + 2) / 3) as v from s where b is true and x != 2",
    { s },
  ).collect();
  assert.deepEqual(rows, [{ k: "tea", n: 5, root: 1, v: 1 }]);
  assert.deepEqual(
    await sql(
      "select distinct x from s where x >= 3 and x <= 5 order by x desc offset 1",
      { s },
    ).collect(),
    [{ x: 3 }],
  );
  assert.deepEqual(await sql("select 1 as v union select 1 as v").collect(), [
    { v: 1 },
  ]);
  assert.deepEqual(
    await sql("select 1 as v union all select 1 as v").collect(),
    [{ v: 1 }, { v: 1 }],
  );
  assert.deepEqual(
    await sql("select coalesce(null,7) as v, 5 % 3 as m, 8 - 1 as d").collect(),
    [{ v: 7, m: 2, d: 7 }],
  );
  assert.throws(() => sql("select made_up(x) from s", { s }), /Unsupported/);
  assert.deepEqual(
    await sql("select count(*) from s group by k having count(*) > 1", {
      s,
    }).collect(),
    [{ count: 2 }],
  );
  assert.throws(() => sqlExpr("x from s"), /one SQL expression/);
});
test("sampling is deterministic across batch sizes and aliases keep columns", async () => {
  const df = range(100).sample(0.25, 42);
  assert.deepEqual(
    await df.collect({ batchSize: 3 }),
    await df.collect({ batchSize: 19 }),
  );
  assert.ok((await df.count_rows()) > 0);
  assert.deepEqual(
    await concat([range(2), range(2, 5)])
      .with_column("n", col("id").add(1))
      .drop("id")
      .withColumnRenamed("n", "x")
      .to_pylist(),
    [{ x: 1 }, { x: 2 }, { x: 3 }, { x: 4 }, { x: 5 }],
  );
});
