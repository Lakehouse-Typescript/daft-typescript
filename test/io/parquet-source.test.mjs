import assert from "node:assert/strict";
import test from "node:test";
import { writeParquet } from "parquet-typescript";
import { fromRows, lit, readParquet } from "daft-typescript";

const rows = [
  { id: 9007199254740993n, note: null },
  { id: 9007199254740994n, note: "paid" },
];
const bytes = writeParquet(
  [
    { name: "id", type: "long" },
    { name: "note", type: "string" },
  ],
  rows,
);
const buffer = Uint8Array.from(bytes).buffer;

test("Parquet scans accept byte views, buffers and reusable positioned readers", async () => {
  const backing = new Uint8Array(bytes.length + 12);
  backing.set(bytes, 5);
  const view = backing.subarray(5, -7);
  const signal = new AbortController().signal;
  let reads = 0;
  const source = {
    size: bytes.length,
    readRange(offset, length, active) {
      assert.equal(this, source);
      assert.ok(active instanceof AbortSignal);
      assert.ok(offset >= 0 && offset + length <= this.size);
      reads++;
      return view.subarray(offset, offset + length);
    },
    close: assert.fail,
  };
  const frame = readParquet(source, { signal });
  assert.equal(reads, 0);
  assert.deepEqual(await frame.collect(), rows);
  assert.ok(reads > 0);
  assert.deepEqual(await frame.select("id").toColumns(), {
    id: rows.map((r) => r.id),
  });
  const legacy = {
    size: bytes.length,
    async read(start, length) {
      return bytes.subarray(start, start + length);
    },
  };
  const inputs = [view, buffer, legacy, source];
  assert.deepEqual(await readParquet(inputs, { signal, limit: 7 }).collect(), [
    ...rows,
    ...rows,
    ...rows,
    rows[0],
  ]);
});

test("Parquet counts and literal projections keep filters and multi-file limits", async () => {
  const frame = readParquet([bytes, buffer, bytes], {
    filter: { column: "id", op: "gt", value: rows[0].id },
    limit: 2n,
  });
  assert.equal(await frame.countRows({ batchSize: 1 }), 2);
  assert.deepEqual(await frame.select(lit("ok").alias("v")).toColumns(), {
    v: ["ok", "ok"],
  });
  assert.equal(await frame.offset(1).limit(5).countRows(), 1);
  assert.deepEqual(await readParquet([bytes, bytes]).offset(1).head(2), [
    rows[1],
    rows[0],
  ]);
});

test("range scans check file sizes, response lengths and cancellation", async () => {
  for (const size of [-1, 2 ** 53, NaN]) {
    await assert.rejects(
      readParquet({ size, readRange: assert.fail }).collect(),
      /Parquet source size/,
    );
  }
  await assert.rejects(
    readParquet({
      size: bytes.length,
      readRange: () => bytes.subarray(0, 1),
    }).collect(),
    /Expected .* Parquet bytes/,
  );
  const controller = new AbortController();
  const reason = new Error("stop reading");
  const source = {
    size: bytes.length,
    async readRange(_offset, _length, signal) {
      controller.abort(reason);
      assert.equal(signal.reason, reason);
      throw new Error("closed");
    },
  };
  await assert.rejects(
    readParquet(source).collect({ signal: controller.signal }),
    (error) => error === reason,
  );
  await assert.rejects(
    readParquet(
      { size: bytes.length, readRange: assert.fail },
      { signal: controller.signal },
    ).collect(),
    (error) => error === reason,
  );
});

test("column discovery reads the Parquet footer and leaves data pages for collection", async () => {
  const payload = "large row".repeat(12_000);
  const file = writeParquet(
    [
      { name: "id", type: "long" },
      { name: "payload", type: "string" },
    ],
    [{ id: 42n, payload }],
    { compression: "uncompressed" },
  );
  const trailer = file.length - 8;
  const footer =
    trailer -
    new DataView(file.buffer, file.byteOffset, file.byteLength).getUint32(
      trailer,
      true,
    );
  let dataReads = 0;
  const source = {
    size: file.length,
    readRange(start, length) {
      if (start < footer && start + length > 4) {
        dataReads++;
      }
      return file.subarray(start, start + length);
    },
  };
  const next = { size: 0, readRange: assert.fail };
  const frame = readParquet([source, next], { columns: ["payload"] });
  assert.deepEqual(await frame.columnNames(), ["payload"]);
  assert.deepEqual(await frame.limit(0).toColumns(), { payload: [] });
  await assert.rejects(
    readParquet(source, { columns: ["unknown"] }).columnNames(),
    /Unknown column/,
  );
  assert.deepEqual(
    await readParquet([source, next], { limit: 0 }).toColumns(),
    { id: [], payload: [] },
  );
  assert.equal(dataReads, 0);
  assert.deepEqual(await frame.limit(1).collect(), [{ payload }]);
  assert.ok(dataReads > 0);
});

test("date mode rounds timestamp ticks down across the Unix epoch", async () => {
  const ticks = [
    -1000001n,
    -1000000n,
    -1001n,
    -1000n,
    -999n,
    -1n,
    0n,
    1n,
    1001n,
    null,
  ];
  const data = ticks.map((t) => ({ us: t, ns: t, id: t }));
  const file = writeParquet(
    [
      { name: "us", type: "timestamp" },
      { name: "ns", type: "timestamptz_ns" },
      { name: "id", type: "long" },
    ],
    data,
  );
  assert.deepEqual(await readParquet(file).collect(), data);
  const result = await readParquet(file, { timestamps: "date" }).toColumns({
    batchSize: 2,
  });
  const dates = (scale) =>
    ticks.map((t) =>
      t == null ? null : new Date(Math.floor(Number(t) / scale)),
    );
  assert.deepEqual(result, { us: dates(1000), ns: dates(1000000), id: ticks });
});

test("a fresh partition listing opens just enough files and releases the iterator on early exit", async () => {
  const events = [];
  const frame = readParquet(async function* ({ signal }) {
    events.push("start");
    try {
      for (let part = 0; part < 3; part++) {
        signal?.throwIfAborted();
        events.push(part);
        yield bytes;
      }
    } finally {
      events.push("closed");
    }
  });
  assert.deepEqual(events, []);
  assert.deepEqual(await frame.columnNames(), ["id", "note"]);
  assert.deepEqual(events.splice(0), ["start", 0, "closed"]);
  assert.deepEqual(await frame.limit(3).collect(), [...rows, rows[0]]);
  assert.deepEqual(events.splice(0), ["start", 0, 1, "closed"]);
  assert.deepEqual(await frame.select("id").toColumns(), {
    id: Array.from({ length: 3 }, () => rows.map((r) => r.id)).flat(),
  });
  assert.deepEqual(events, ["start", 0, 1, 2, "closed"]);
});

test("partition listings receive the action signal and close after cancellation or a read error", async () => {
  const controller = new AbortController();
  const reason = new Error("stop listing");
  let closed = 0;
  const frame = readParquet(async function* ({ signal }) {
    try {
      assert.equal(signal, controller.signal);
      yield bytes;
      assert.fail("a cancelled scan requested another file");
    } finally {
      closed++;
    }
  });
  const stream = frame.iterRows({ batchSize: 1, signal: controller.signal });
  assert.deepEqual((await stream.next()).value, rows[0]);
  controller.abort(reason);
  await assert.rejects(stream.next(), (e) => e === reason);
  assert.equal(closed, 1);

  const broken = readParquet(async function* () {
    try {
      yield {
        size: 42,
        readRange() {
          throw reason;
        },
      };
    } finally {
      closed++;
    }
  });
  await assert.rejects(broken.collect(), (e) => e === reason);
  assert.equal(closed, 2);
});

test("a listing cancelled between files rejects partial results with the caller's reason", async () => {
  for (const action of [false, true]) {
    for (const fail of [false, true]) {
      const controller = new AbortController();
      const reason = new Error("stop discovering files");
      const options = { signal: controller.signal };
      const frame = readParquet(
        async function* ({ signal }) {
          yield bytes;
          await Promise.resolve();
          controller.abort(reason);
          assert.equal(signal.reason, reason);
          if (fail) {
            throw new Error("listing closed");
          }
        },
        action ? {} : options,
      );
      await assert.rejects(
        frame.collect(action ? options : {}),
        (error) => error === reason,
      );
    }
  }
});

test("a failed next() closes the partition cursor exactly once", async () => {
  let pulls = 0,
    closes = 0;
  const failure = new Error("listing unavailable");
  const frame = readParquet(() => ({
    [Symbol.asyncIterator]() {
      return {
        async next() {
          if (pulls++ === 0) {
            return { done: false, value: bytes };
          }
          throw failure;
        },
        async return() {
          closes++;
          return { done: true };
        },
      };
    },
  }));
  await assert.rejects(frame.collect(), (error) => error === failure);
  assert.equal(closes, 1);
});

test("empty listings preserve declared columns and validate limits before opening", async () => {
  let opened = 0;
  const empty = async function* () {
    opened++;
    yield* [];
  };
  const frame = readParquet(empty, { columns: ["id", "note"] });
  assert.deepEqual(await frame.columnNames(), ["id", "note"]);
  assert.deepEqual(await frame.select("note").toColumns(), { note: [] });
  assert.deepEqual(
    await readParquet([], { columns: ["id"], limit: 0 }).toColumns(),
    { id: [] },
  );
  assert.equal(opened, 2);
  for (const limit of [-1, -1n, 0.5, Number.MAX_SAFE_INTEGER + 1, 2n ** 63n]) {
    await assert.rejects(readParquet(empty, { limit }).columnNames(), /limit/);
    await assert.rejects(readParquet(empty, { limit }).collect(), /limit/);
  }
  assert.equal(opened, 2);
  assert.deepEqual(
    await readParquet(bytes, { limit: 2n ** 63n - 1n }).collect(),
    rows,
  );
});

function trackedFile(data) {
  const reads = [];
  const file = {
    size: data.length,
    readRange(start, length) {
      reads.push([start, start + length]);
      return data.subarray(start, start + length);
    },
  };
  return { file, reads };
}

test("a filtered preview reuses the header, trailer and footer inside one scan", async () => {
  const { file, reads } = trackedFile(bytes);
  const frame = readParquet(file, {
    filter: { column: "id", op: "eq", value: rows[1].id },
  });
  assert.deepEqual(await frame.limit(1).collect(), [rows[1]]);
  assert.equal(reads.length, 4);
  assert.equal(
    new Set(reads.map(([start, end]) => start + "-" + end)).size,
    reads.length,
  );
  const first = reads.splice(0);
  assert.deepEqual(await frame.limit(1).collect(), [rows[1]]);
  assert.deepEqual(reads, first);
});

test("the decoder fetches only missing bytes when its window overlaps metadata", async () => {
  const { file, reads } = trackedFile(bytes);
  assert.deepEqual(await readParquet(file).collect(), rows);
  let next = 0;
  for (const [start, end] of reads.sort(([a], [b]) => a - b)) {
    assert.equal(start, next);
    next = end;
  }
  assert.equal(next, bytes.length);
  // Tight retention budgets also work when only the header fits.
  for (const readAheadBufferBytes of [1, 4, 12]) {
    assert.deepEqual(
      await readParquet(file, {
        readLimits: { readAheadBufferBytes },
      }).collect(),
      rows,
    );
  }
});

test("a decoder window fully covered by a large footer uses no new metadata reads", async () => {
  const schema = [
    { name: "id", type: "long" },
    { name: "note", type: "string" },
  ];
  const data = Array.from({ length: 140 }, (_, i) => ({
    id: BigInt(i),
    note: "row " + i,
  }));
  const encoded = Buffer.concat(
    await Array.fromAsync(
      fromRows(data).toParquetStream({ schema, batchRows: 1 }),
    ),
  );
  const footer = encoded.length - 8 - encoded.readUInt32LE(encoded.length - 8);
  assert.ok(encoded.length - footer > 16384);
  const { file, reads } = trackedFile(encoded);
  assert.deepEqual(await readParquet(file).limit(1).collect(), [data[0]]);
  assert.equal(
    reads.filter(([start, end]) => start === 0 || end > footer).length,
    3,
  );
});

test("the next action sees a new schema at the same size and offsets", async () => {
  const encode = (name, id) =>
    writeParquet([{ name, type: "long" }], [{ [name]: id }]);
  let current = encode("id", 1n);
  const file = {
    size: current.length,
    readRange(start, n) {
      return current.subarray(start, start + n);
    },
  };
  const frame = readParquet(file);
  assert.deepEqual(await frame.collect(), [{ id: 1n }]);
  current = encode("ix", 2n);
  assert.equal(current.length, file.size);
  assert.deepEqual(await frame.collect(), [{ ix: 2n }]);
});

test("a partial window still propagates source errors and cancellation", async () => {
  for (const abort of [false, true]) {
    const ctl = new AbortController();
    const reason = new Error("changed during decode");
    const file = {
      size: bytes.length,
      readRange(start, n, signal) {
        if (start === 4) {
          if (abort) {
            ctl.abort(reason);
            assert.equal(signal.reason, reason);
          } else {
            throw reason;
          }
        }
        return bytes.subarray(start, start + n);
      },
    };
    await assert.rejects(
      readParquet(file).collect({ signal: ctl.signal }),
      (error) => error === reason,
    );
  }
});

test("legacy INT96 timestamps keep exact ticks and floor dates before the epoch", async () => {
  // PyArrow wrote this single INT96 column with use_deprecated_int96_timestamps=True.
  const { readFile } = await import("node:fs/promises");
  const parquet = await import("parquet-typescript");
  const input = await readFile(
    new URL("./nanosecond-quotes.parquet", import.meta.url),
  );
  const start = 1_700_000_000_000_000_000n;
  const ticks = async (options) =>
    (await readParquet(input, options).collect()).map((row) => row.at);
  const micros = [-1n, null, start / 1000n, start / 1000n];
  assert.deepEqual(await ticks({ int96Unit: "us" }), micros);
  assert.deepEqual(await ticks({ timestamps: "date" }), [
    new Date(-1),
    null,
    new Date(Number(start / 1000000n)),
    new Date(Number(start / 1000000n)),
  ]);
  if ("int96Units" in parquet) {
    const nanos = [-1n, null, start, start + 2n];
    assert.deepEqual(await ticks(), nanos);
    assert.deepEqual(await ticks({ int96Unit: "ns" }), nanos);
    assert.deepEqual(
      await ticks({ int96Unit: "ns", timestamps: "date" }),
      await ticks({ timestamps: "date" }),
    );
  } else {
    assert.deepEqual(await ticks(), micros);
    await assert.rejects(ticks({ int96Unit: "ns" }), /int96Unit/);
  }
});
