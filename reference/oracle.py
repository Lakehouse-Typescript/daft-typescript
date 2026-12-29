"""Independent reference results for the deterministic JavaScript cases."""
import json
import sys
from pathlib import Path

import daft
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.ipc as ipc
import pyarrow.parquet as pq
from daft import col, functions as f


def run(case):
    df = daft.from_pydict(case["data"])
    right = daft.from_pydict(case["other"])
    x, y, k, v = col("x"), col("y"), col("k"), col("v")
    window = daft.Window().partition_by("k").order_by("i")
    dtype = daft.DataType.embedding(daft.DataType.float32(), 2)
    data, other = case["data"], case["other"]
    vectors = daft.from_pydict({
        "a": [[n + 1, data["x"][n] or 0] for n in data["i"]],
        "b": [[data["y"][n] or 0, n + 1] for n in data["i"]],
    })
    a, b = col("a").cast(dtype), col("b").cast(dtype)
    times = daft.from_pydict({"k": other["k"], "t": [2 * i for i in range(len(other["k"]))], "value": other["x"]})
    left_keys, right_keys = df.select("k"), right.select("k")
    results = {
        "rolling": df.select("i", x.sum().over(window.rows_between(-1, 1)).alias("total")),
        "union": left_keys.union(right_keys),
        "union_all": left_keys.union_all(right_keys),
        "union_by_name": df.select("k", "x").union_by_name(right_keys),
        "union_all_by_name": df.select("k", "x").union_all_by_name(right_keys),
        "intersect": left_keys.intersect(right_keys),
        "intersect_all": left_keys.intersect_all(right_keys),
        "except_distinct": left_keys.except_distinct(right_keys),
        "except_all": left_keys.except_all(right_keys),
        "vectors": vectors.select(f.cosine_similarity(a, b).alias("cos"), f.dot_product(a, b).alias("dot"), f.euclidean_distance(a, b).alias("l2")),
        "window": df.select("i", f.row_number().over(window).alias("rn"), f.lag(x).over(window).alias("prev"), x.sum().over(window).alias("total")),
        "top": df.sort(["k", "x", "i"], desc=[True, False, False]).limit(4),
        "membership": df.select(x.is_in([2, None]).alias("maybe")),
        "membership_valid": df.select(x.is_in([1, 2]).alias("found")),
        "conditional": df.select(f.when(x < 2, y).otherwise(0).alias("n")),
        "rounded": df.select(f.round(x * 0.5).alias("x")),
        "list_distinct": df.select(f.list_distinct(v).alias("v")),
        "arithmetic": df.select((x + y * 2).alias("n"), (x >= 1).alias("p")),
        "boolean": df.select(((x > 1) & (y < 4)).alias("both"), ((x > 1) | (y < 4)).alias("either")),
        "where": df.where((x > 0) & (y <= 4)),
        "fill": df.select(f.fill_null(x, 0).alias("val"), f.is_null(k).alias("missing")),
        "sort": df.sort(["k", "x", "i"], desc=[True, False, False]),
        "distinct": df.select("k", "x").distinct(),
        "group": df.groupby("k").agg(
            x.sum().alias("sum"), x.min().alias("min"), x.max().alias("max"),
            x.mean().alias("mean"), x.count().alias("count"),
            f.count_distinct(x).alias("distinct"), f.stddev(x).alias("stddev")
        ),
        "global": df.agg(x.sum().alias("x"), y.mean().alias("y"), f.list_agg(x).alias("list")),
        "empty": df.where(x > 100).agg(x.sum().alias("x"), x.count().alias("n"), f.list_agg(y).alias("v")),
        "explode": df.explode("v", index_column="pos"),
        "lists": df.select(f.list_count(v).alias("n"), f.list_sum(v).alias("sum")),
        "text": df.select(f.upper(k).alias("u"), f.length(k).alias("len")),
        "offset": df.offset(2).limit(3),
        "unpivot": df.unpivot(["i"], ["x", "y"]),
    }
    for mode in ("inner", "left", "right", "outer", "semi", "anti"):
        results[mode] = df.join(right, on="k", how=mode)
    for strategy in ("backward", "forward", "nearest"):
        results["asof_" + strategy] = df.join_asof(times, left_on="i", right_on="t", by="k", strategy=strategy)
    return {name: frame.to_pylist() for name, frame in results.items()}


def interop(folder):
    from_ts = pq.read_table(folder / "ts.parquet")
    with ipc.open_file(folder / "ts.arrow") as reader:
        arrow = reader.read_all()
    assert from_ts.to_pylist() == arrow.to_pylist()
    pq.write_table(arrow, folder / "python.parquet", compression="snappy")
    with ipc.new_file(str(folder / "python.arrow"), arrow.schema) as writer:
        writer.write_table(arrow)
    return from_ts.to_pylist()


def timestamps(folder):
    ticks = [-1000001, -1000000, -1001, -1000, -999, -1, 0, 1, 999, 1000, 1001, 1000001, None]
    columns = {unit: pa.array(ticks, type=pa.timestamp(unit)) for unit in ("ms", "us", "ns")}
    table = pa.table(columns)
    pq.write_table(table, folder / "ticks.parquet", row_group_size=5, version="2.6")
    pq.write_table(table, folder / "legacy.parquet", use_deprecated_int96_timestamps=True)
    return {
        unit: pc.floor_temporal(values, unit="millisecond").cast(pa.timestamp("ms")).cast(pa.int64()).to_pylist()
        for unit, values in columns.items()
    }


def image(folder):
    frame = daft.from_pydict({"data": [(folder / "colors.png").read_bytes()]})
    decoded = f.decode_image(col("data"))
    row = frame.select(f.image_width(decoded).alias("width"), f.image_height(decoded).alias("height"),
                       f.image_to_tensor(decoded).alias("rgb")).to_pylist()[0]
    row["rgb"] = row["rgb"].tolist()
    return row


payload = json.load(sys.stdin)
print(json.dumps({
    "daft": daft.__version__, "arrow": pa.__version__,
    "results": [run(case) for case in payload["cases"]],
    "files": interop(Path(payload["dir"])),
    "pixels": image(Path(payload["dir"])),
    "millis": timestamps(Path(payload["dir"])),
}, allow_nan=False))
