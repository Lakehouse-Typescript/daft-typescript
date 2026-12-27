import { test } from "node:test";
import assert from "node:assert/strict";
import { torch, nn } from "pytorch-typescript";
import {
  audioValue,
  chunkText,
  col,
  decodeAudio,
  decodeDocument,
  decodeImage,
  decodeVideo,
  embedText,
  encodeImageValue,
  encodeWav,
  fromColumns,
  fromRows,
  imageValue,
  similarity,
  decodeImageValue,
  embeddingValue,
  functions as f,
} from "daft-typescript";

const pixels = Uint8Array.from([
  255, 0, 0, 255, 0, 0, 255, 255, 0, 255, 0, 255, 100, 100, 100, 0,
]);
const image = imageValue(2, 2, pixels);
test("PNG decode, crop, grayscale, resize, hash and tensor layout", async () => {
  const data = encodeImageValue(image);
  const df = fromColumns({ data: [data, null] }).withColumn(
    "img",
    decodeImage("data"),
  );
  assert.deepEqual((await df.schema())[1], {
    name: "img",
    type: "image",
    shape: [2, 2, 4],
    nullable: true,
  });
  const [r, n] = await df
    .select(
      f.imageWidth("img").alias("w"),
      f.imageHeight("img").alias("h"),
      col("img").image.crop(0, 1, 1, 1).image.resize(2, 1).alias("crop"),
      col("img").image.grayscale().alias("gray"),
      col("img")
        .image.toTensor({ normalize: true, layout: "CHW" })
        .alias("chw"),
      f.imageHash("img").alias("hash"),
    )
    .collect();
  assert.deepEqual([r.w, r.h], [2, 2]);
  assert.deepEqual([...r.crop.data], [0, 255, 0, 255, 0, 255, 0, 255]);
  assert.deepEqual([...r.gray.data.slice(0, 4)], [76, 76, 76, 255]);
  assert.deepEqual(r.chw.shape, [3, 2, 2]);
  assert.deepEqual([...r.chw.data.slice(0, 3)], [1, 0, 0]);
  assert.match(r.hash, /^[0-9a-f]{16}$/);
  assert.ok(Object.values(n).every((v) => v === null));
  assert.deepEqual((await decodeImageValue(data)).data, pixels);
  await assert.rejects(decodeImageValue(data, { maxPixels: 3 }), /maxPixels/);
  assert.equal(
    (await decodeImageValue(encodeImageValue(image, "jpeg"))).width,
    2,
  );
});
test("invalid images and bounded crop failures retain context", async () => {
  const data = fromColumns({ bad: [new Uint8Array(2)] });
  await assert.rejects(
    data.select(decodeImage("bad")).collect(),
    /bad at batch row 0/,
  );
  assert.deepEqual(
    await data.select(decodeImage("bad", { onError: "null" })).collect(),
    [{ bad: null }],
  );
  await assert.rejects(
    fromRows([{ image }])
      .select(col("image").image.crop(2, 1, 1, 2))
      .collect(),
    /beyond/,
  );
});
test("bilinear interpolation preserves straight-alpha edge colors", async () => {
  const img = imageValue(2, 1, Uint8Array.of(255, 0, 0, 255, 0, 0, 255, 0));
  const [r] = await fromRows([{ img }])
    .select(col("img").image.resize(1, 1))
    .collect();
  assert.deepEqual(Array.from(r.img.data), [255, 0, 0, 128]);
});
test("WAV PCM, resampling, mono mixing, trimming, metadata and RMS", async () => {
  const audio = audioValue(
    Float64Array.from([0.5, 0.5, -0.5, -0.5, 0.5, 0.5, -0.5, -0.5]),
    4,
    2,
  );
  const wav = encodeWav(audio);
  const df = fromColumns({ wav: [wav] }).withColumn(
    "audio",
    decodeAudio("wav"),
  );
  const [row] = await df
    .select(
      col("audio").audio.metadata().alias("meta"),
      col("audio").audio.rms().alias("rms"),
      col("audio")
        .audio.resample(8, true)
        .audio.slice(0.25, 0.75)
        .audio.samples()
        .alias("excerpt"),
    )
    .collect();
  assert.deepEqual(row.meta, {
    frames: 4,
    channels: 2,
    sampleRate: 4,
    duration: 1,
  });
  assert.equal(row.rms, 0.5);
  assert.deepEqual([...row.excerpt], [-0.5, 0, 0.5, 0]);
  await assert.rejects(
    df.select(decodeAudio("wav", { maxSamples: 2 })).collect(),
    /sample count/,
  );
  await assert.rejects(
    fromColumns({ a: [wav.slice(0, -1)] })
      .select(decodeAudio("a"))
      .collect(),
    /Truncated/,
  );
});
test("GIF frame extraction and timestamps", async () => {
  const gif = Buffer.from(
    "R0lGODlhAQABAIAAAAAAAP///ywAAAAAAQABAAACAUwAOw==",
    "base64",
  );
  const df = fromColumns({ data: [gif] }).withColumn(
    "video",
    decodeVideo("data"),
  );
  const [row] = await df
    .select(
      col("video").video.frames({ timestamps: true }).alias("frames"),
      f.videoMetadata("video"),
    )
    .collect();
  assert.equal(row.video.width, 1);
  assert.equal(row.video.frames, 1);
  assert.equal(row.frames[0].timestamp, 0);
  assert.equal(row.frames[0].frame.data.length, 4);
});
test("documents keep page order, decode HTML entities, omit scripts and split by Unicode code point", async () => {
  const data = fromColumns({
    html: [
      "<html><head>ignore</head><p>A &amp; B</p><script>ignore</script><div>Next</div></html>",
    ],
    txt: ["one\ftwo"],
  });
  const [r] = await data
    .select(
      decodeDocument("html").document.text(),
      decodeDocument("txt").document.pages(),
    )
    .collect();
  assert.equal(r.html, "A & B\nNext");
  assert.deepEqual(r.txt, ["one", "two"]);
  assert.deepEqual(chunkText("abc🐝def", 4, 1), ["abc🐝", "🐝def"]);
  assert.throws(() => chunkText("x", 3, 3), /overlap/);
});
function pdfFixture() {
  const stream = "BT /F1 12 Tf 30 140 Td (A short page) Tj ET";
  const objects = [
    "<< /Type /Catalog /Pages 2 0 R >>",
    "<< /Type /Pages /Kids [3 0 R] /Count 1 >>",
    "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 200 200] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>",
    "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>",
    `<< /Length ${stream.length} >>\nstream\n${stream}\nendstream`,
  ];
  let body = "%PDF-1.4\n",
    xref = "xref\n0 6\n0000000000 65535 f \n";
  objects.forEach((obj, i) => {
    xref += `${String(body.length).padStart(10, "0")} 00000 n \n`;
    body += `${i + 1} 0 obj\n${obj}\nendobj\n`;
  });
  return Buffer.from(
    body +
      xref +
      `trailer\n<< /Size 6 /Root 1 0 R >>\nstartxref\n${body.length}\n%%EOF\n`,
  );
}
test("PDF text extraction preserves caller-owned bytes", async () => {
  const data = pdfFixture(),
    snapshot = Buffer.from(data);
  const [row] = await fromRows([{ data }])
    .select(decodeDocument("data"))
    .collect();
  assert.deepEqual(row.data.pages, ["A short page"]);
  assert.deepEqual(data, snapshot);
});
test("batch embeddings skip nulls and feed similarity and vector search", async () => {
  const calls = [];
  const df = fromColumns({ text: ["red", null, "blue", "rose"] }).withColumn(
    "vec",
    embedText(
      "text",
      async (batch) => {
        calls.push(batch);
        return batch.map((t) =>
          t === "red" ? [2, 0] : t === "rose" ? [1, 1] : [0, 2],
        );
      },
      { dimensions: 2, batchSize: 2, normalize: true },
    ),
  );
  const rows = await df
    .withColumn("score", col("vec").embedding.cosineSimilarity([1, 0]))
    .sort("score", { desc: true, nullsFirst: false })
    .collect();
  assert.deepEqual(calls, [["red", "blue"], ["rose"]]);
  assert.deepEqual(
    rows.map((r) => r.text),
    ["red", "rose", "blue", null],
  );
  assert.ok(Math.abs(rows[1].score - Math.SQRT1_2) < 1e-6);
  assert.equal(similarity([0, 0], [1, 1]), null);
  assert.equal(similarity([1, 2], [4, 6], "euclidean"), 5);
  assert.equal(similarity([1, 2], [4, 6], "dot"), 16);
  assert.throws(() => similarity([1], [1, 2]), /dimensions/);
  assert.throws(() => embeddingValue([NaN]), /finite/);
});
test("PyTorch CPU inference processes a batch and detaches each output", async () => {
  const linear = new nn.Linear(2, 1).eval();
  torch.noGrad(() => {
    linear.weight.copy_(torch.tensor([[2, -1]]));
    linear.bias.copy_(torch.tensor([1]));
  });
  const df = fromColumns({ features: [[1, 3], null, [4, 2]] });
  const rows = await df
    .withColumn("out", col("features").tensor.infer(linear))
    .collect();
  assert.deepEqual(
    rows.map((r) => r.out?.toArray() ?? null),
    [[0], null, [7]],
  );
  assert.equal(rows[0].out.requiresGrad, false);
  await assert.rejects(
    df.select(col("features").tensor.infer(() => torch.tensor(0))).collect(),
    /one model output/,
  );
});
