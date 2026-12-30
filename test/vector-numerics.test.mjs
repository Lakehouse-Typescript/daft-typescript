import assert from "node:assert/strict";
import test from "node:test";
import {
  col,
  embedText,
  fromColumns,
  normalize,
  similarity,
} from "daft-typescript";

test("cosine preserves direction across the Float64 range", async () => {
  const x = col("x").embedding;
  for (const scale of [
    1e100,
    1e200,
    1e-100,
    1e-200,
    Number.MIN_VALUE,
    Number.MAX_VALUE,
  ]) {
    const query = new Float64Array([scale, 0]);
    const data = fromColumns({
      x: [query, [0, scale], [-scale, 0], [0, 0], null],
    });
    assert.deepEqual(
      await data
        .select(
          x.cosineSimilarity(query).alias("cos"),
          x.cosineDistance(query).alias("distance"),
        )
        .toColumns({ batchSize: 1 }),
      { cos: [1, 0, -1, null, null], distance: [0, 1, 2, null, null] },
    );
    assert.equal(similarity([scale, scale], [1, -1]), 0);
  }
  assert.equal(similarity([1e-300, 0], [1e300, 0]), 1);
  assert.equal(similarity([0, 0], [1e300, 1e300], "cosineDistance"), null);
});

test("Euclidean distances keep finite differences and dot products retain small residuals", () => {
  for (const scale of [1e200, 1e-200, 1e-300]) {
    const v = [3 * scale, 4 * scale];
    const distance = similarity(v, [0, 0], "euclidean");
    assert.ok(Math.abs(distance / scale - 5) < 1e-14);
    assert.equal(similarity(v, v, "euclidean"), 0);
    assert.equal(similarity(v, [0, 0], "manhattan"), v[0] + v[1]);
  }
  const tiny = 2 ** -538;
  const small = new Float64Array(4).fill(tiny);
  assert.equal(similarity(small, small, "dot"), Number.MIN_VALUE);
  const max = Number.MAX_VALUE;
  assert.equal(similarity([max, -max], [max, max], "dot"), 0);
  for (const value of [Number.MIN_VALUE, 1e-300, 2, -max]) {
    assert.equal(similarity([max, 1, -max], [max, value, max], "dot"), value);
  }
  assert.equal(similarity([max, max], [1, 1], "dot"), Infinity);
  assert.equal(
    similarity([max, 1, -max, 1], [max, 1, max, 2 ** -53], "dot"),
    1,
  );
  assert.equal(similarity([max, max, -max], [1, 1, 1], "dot"), max);
  assert.equal(similarity([max, max], [-max, -max], "euclidean"), Infinity);
  assert.equal(similarity([1e16, 1, -1e16], [1, 1, 1], "dot"), 1);
  for (const metric of [
    "dot",
    "cosine",
    "cosineDistance",
    "euclidean",
    "manhattan",
  ]) {
    assert.throws(() => similarity([1, Infinity], [1, 2], metric), /finite/);
    assert.throws(() => similarity([0, 0], [1, NaN], metric), /finite/);
  }
});

test("normalization scales before conversion to Float32, including in embedding batches", async () => {
  const expected = Float32Array.of(0.6, -0.8);
  const values = [new Float64Array([3e290, -4e290]), [3e-290, -4e-290]];
  for (const v of values) {
    assert.deepEqual(normalize(v), expected);
  }
  assert.deepEqual(normalize([0, 0]), new Float32Array(2));
  assert.throws(() => normalize([Infinity]), /finite/);
  assert.throws(() => normalize([]), /dimensions/);
  const frame = fromColumns({ text: ["a", "b"] });
  const vectors = embedText("text", async () => values, {
    dimensions: 2,
    normalize: true,
  });
  assert.deepEqual(await frame.select(vectors.alias("x")).toColumns(), {
    x: [expected, expected],
  });
  const wrong = embedText("text", async () => values, {
    dimensions: 3,
    normalize: true,
  });
  await assert.rejects(frame.select(wrong).collect(), /dimensions/);
});
