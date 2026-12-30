import assert from "node:assert/strict";
import test from "node:test";
import {
  fromColumns,
  fromRows,
  fromSource,
  range,
  readParquet,
} from "daft-typescript";

function tracked(events, prefix, rows, names) {
  let used = false;
  return fromSource(function* () {
    assert.equal(used, false);
    used = true;
    try {
      for (const [i, row] of rows.entries()) {
        events.push(prefix + i);
        yield row;
      }
    } finally {
      events.push("close " + prefix);
    }
  }, names);
}

test("union previews read only the requested prefix when columns are known", async () => {
  for (const op of ["union", "unionByName", "unionAllByName"]) {
    const events = [];
    const left = tracked(events, "l", [{ id: 1 }, { id: 2 }], ["id"]);
    const right = tracked(
      events,
      "r",
      [{ id: 1 }],
      op === "union" ? ["id"] : ["id", "b"],
    );
    const combined = left[op](right);
    assert.deepEqual(
      await combined.columnNames(),
      op === "union" ? ["id"] : ["id", "b"],
    );
    assert.deepEqual(events, []);
    assert.deepEqual(
      await combined.head(1),
      op === "union" ? [{ id: 1 }] : [{ id: 1, b: null }],
    );
    assert.deepEqual(events, ["l0", "close l"]);
  }
});

test("inferred schemas use each source once and close both on preview or error", async () => {
  for (const op of ["unionByName", "unionAllByName", "concat"]) {
    const events = [];
    const left = tracked(events, "l", [{ id: 1 }, { id: 2 }]);
    const right = tracked(events, "r", [{ b: "x" }, { b: "y" }]);
    const page = left[op](right).head(1);
    if (op === "concat") {
      await assert.rejects(page, /identical column/);
    } else {
      assert.deepEqual(await page, [{ id: 1, b: null }]);
    }
    assert.deepEqual(events.sort(), ["close l", "close r", "l0", "r0"]);
  }
});

test("intersections and differences stop reading left as soon as a preview is complete", async () => {
  for (const op of [
    "intersect",
    "intersectAll",
    "exceptDistinct",
    "exceptAll",
  ]) {
    const events = [];
    const left = tracked(
      events,
      "l",
      [{ id: 0 }, { id: 1 }, { id: 2 }],
      ["id"],
    );
    const frame = left[op](range(1));
    const intersect = op.startsWith("intersect");
    assert.deepEqual(await frame.head(1), [{ id: intersect ? 0 : 1 }]);
    assert.deepEqual(
      events,
      intersect ? ["l0", "close l"] : ["l0", "l1", "close l"],
    );
  }
  const events = [];
  const left = tracked(events, "l", [{ id: 0 }, { id: 1 }, { id: 2 }], ["id"]);
  assert.deepEqual(await left.intersect(range(1)).collect({ batchSize: 1 }), [
    { id: 0 },
  ]);
  assert.deepEqual(events, ["l0", "close l"]);
});

test("set operations use complete rows before projection, preserving multiplicities and key types", async () => {
  const a = fromColumns({
    k: [1, 1, 1, 1n, null, null, NaN, NaN],
    v: [[1], [1], [2], [1], null, null, [], []],
  });
  const b = fromColumns({
    k: [1, null, 1n, NaN, 2],
    v: [[1], null, [1n], [], []],
  });
  const expected = {
    intersect: [1, null, NaN],
    intersectAll: [1, null, NaN],
    exceptDistinct: [1, 1n],
    exceptAll: [1, 1, 1n, null, NaN],
    union: [1, 1, 1n, null, NaN, 1n, 2],
  };
  for (const [op, k] of Object.entries(expected)) {
    for (const batchSize of [1, 3, 64]) {
      assert.deepEqual(
        await a[op](b).select("k").toColumns({ batchSize }),
        { k },
        op,
      );
    }
    assert.deepEqual(await a.limit(0)[op](b.limit(0)).toColumns(), {
      k: [],
      v: [],
    });
  }
  const left = fromRows([{ ["__proto__"]: 1, x: null }]);
  const right = fromRows([
    { x: null, ["__proto__"]: 1, y: null },
    { x: 2, y: 3 },
  ]);
  assert.deepEqual(await left.unionByName(right).collect({ batchSize: 1 }), [
    { ["__proto__"]: 1, x: null, y: null },
    { ["__proto__"]: null, x: 2, y: 3 },
  ]);
});

test("an empty file listing still contributes its side of a by-name union", async () => {
  for (const op of ["unionAllByName", "unionByName"]) {
    for (const [a, b] of [
      [range(3), readParquet([])],
      [readParquet([]), range(3)],
    ]) {
      assert.deepEqual(await a[op](b).toColumns({ batchSize: 1 }), {
        id: [0, 1, 2],
      });
    }
  }
});
