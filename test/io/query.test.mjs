import assert from "node:assert/strict";
import test from "node:test";
import { DataFrame, fromQueryResult, fromQueryStream } from "daft-typescript";

test("query results snapshot ordered columns and values", async () => {
  const columns = [{ name: "item", type: "STRING" }, { name: "id" }];
  const rows = [{ id: 9007199254740993n, item: null }];
  const frame = DataFrame.fromQueryResult({ columns, rows });
  const empty = fromQueryResult({ columns, rows: [] });
  rows[0].id = 1n;
  columns.reverse();
  assert.deepEqual(await frame.columnNames(), ["item", "id"]);
  assert.deepEqual(await frame.collect(), [
    { item: null, id: 9007199254740993n },
  ]);
  assert.deepEqual(await empty.toColumns(), { item: [], id: [] });
  const date = new Date(1000);
  const bytes = new Uint8Array([1, 2]);
  const positional = fromQueryResult({
    columns: ["__proto__", "constructor", "10", "2"],
    rows: [[date, bytes, "10.00", false]],
  });
  assert.deepEqual(await positional.columnNames(), [
    "__proto__",
    "constructor",
    "10",
    "2",
  ]);
  assert.deepEqual(await positional.collect(), [
    { ["__proto__"]: date, constructor: bytes, 10: "10.00", 2: false },
  ]);
});

test("query inputs require unambiguous aliases and a value for each column", () => {
  for (const columns of [["a", { name: "a" }], [""], [{}], [null], null]) {
    assert.throws(() => fromQueryResult({ columns, rows: [] }), /column/i);
  }
  for (const rows of [
    null,
    [null],
    [3],
    [["a"], { a: 2 }],
    [[1, 2]],
    [[]],
    [Array(1)],
    [{ b: 1 }],
    [{ a: 1, b: 2 }],
    [{ a: undefined }],
    [Object.create({ a: 1 })],
  ]) {
    assert.throws(() => fromQueryResult({ columns: ["a"], rows }), /query/i);
  }
});

test("stream actions open fresh cursors and release them after previews and failures", async () => {
  let opened = 0,
    closed = 0,
    read = 0;
  const source = (columns = ["id"]) => {
    opened++;
    return {
      columns,
      rows: {
        [Symbol.asyncIterator]() {
          return this;
        },
        async next() {
          read++;
          return { value: [1n], done: false };
        },
        async return() {
          closed++;
          return { done: true };
        },
      },
    };
  };
  const frame = fromQueryStream(async () => source());
  assert.equal(opened, 0);
  assert.deepEqual(await frame.columnNames(), ["id"]);
  assert.deepEqual([opened, closed, read], [1, 1, 0]);
  assert.deepEqual(await frame.limit(1).collect(), [{ id: 1n }]);
  assert.deepEqual([opened, closed, read], [2, 2, 1]);
  await assert.rejects(
    fromQueryStream(() => source(["a", "a"])).collect(),
    /Duplicate/,
  );
  await assert.rejects(
    fromQueryStream(() => source(["a", "b"])).collect(),
    /value/,
  );
  assert.deepEqual([opened, closed, read], [4, 4, 2]);
});

test("streaming handles empty results, named rows and cancellation", async () => {
  const controller = new AbortController();
  let closed = false;
  const frame = fromQueryStream(({ signal }) => {
    assert.equal(signal, controller.signal);
    return {
      columns: [{ name: "n" }],
      rows: (async function* () {
        try {
          yield { n: 0 };
          yield { n: 1 };
        } finally {
          closed = true;
        }
      })(),
    };
  });
  const rows = frame.iterRows({ signal: controller.signal, batchSize: 1 });
  assert.deepEqual((await rows.next()).value, { n: 0 });
  controller.abort(new Error("stop"));
  await assert.rejects(
    rows.next(),
    (error) => error === controller.signal.reason,
  );
  assert.ok(closed);
  const empty = fromQueryStream(() => ({
    columns: ["a"],
    rows: (async function* () {})(),
  }));
  assert.deepEqual(await empty.toColumns(), { a: [] });
});

test("cancelled query streams preserve the reason across open, read and cleanup errors", async () => {
  for (const phase of ["open", "read", "close"]) {
    const controller = new AbortController();
    const reason = new Error(`cancel during ${phase}`);
    let closed = 0;
    const frame = fromQueryStream(async () => {
      if (phase === "open") {
        controller.abort(reason);
        throw new Error("connection closed");
      }
      return {
        columns: ["id"],
        rows: {
          [Symbol.asyncIterator]() {
            return this;
          },
          async next() {
            if (phase === "read") {
              controller.abort(reason);
              throw new Error("read interrupted");
            }
            return { done: false, value: [1n] };
          },
          async return() {
            closed++;
            if (phase === "close") {
              controller.abort(reason);
            }
            throw new Error("cursor closed");
          },
        },
      };
    });
    await assert.rejects(
      frame.limit(1).collect({ signal: controller.signal }),
      (error) => error === reason,
    );
    assert.equal(closed, phase === "open" ? 0 : 1);
  }
});

test("named query rows preserve special keys and independent values", async () => {
  const columns = ["__proto__", "constructor", "id"];
  const rows = [1n, 2n].map((id) => ({
    ["__proto__"]: { id },
    constructor: null,
    id,
  }));
  const frame = fromQueryResult({ columns, rows });
  const result = await frame.collect();
  assert.deepEqual(result, rows);
  assert.equal(Object.getPrototypeOf(result[0]), Object.prototype);
  assert.notEqual(result[0], rows[0]);
});
