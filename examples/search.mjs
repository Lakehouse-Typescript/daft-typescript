// Run `npm run demo` from the repository root.

import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  col,
  decodeImage,
  encodeImageValue,
  imageValue,
  readFiles,
  readLance,
} from "daft-typescript";

const dir = await mkdtemp(join(tmpdir(), "palette-"));
try {
  for (const [name, r, g, b] of [
    ["brick", 180, 54, 35],
    ["ocean", 20, 70, 200],
    ["sky", 120, 180, 255],
  ]) {
    const rgba = Uint8Array.from([r, g, b, 255, r, g, b, 255]);
    const image = imageValue(2, 1, rgba);
    await writeFile(join(dir, name + ".png"), encodeImageValue(image));
  }
  // Compute the mean RGB channels in one tensor operation per batch.
  const colors = readFiles(join(dir, "*.png"))
    .withColumn("image", decodeImage("file"))
    .withColumn("rgb", col("image").image.toTensor({ normalize: true }))
    .withColumn(
      "vec",
      col("rgb")
        .tensor.infer((batch) => batch.mean([1, 2]))
        .embedding.cast(3),
    )
    .select(
      col("path")
        .str.extract(/([^/\\]+)\.png$/, 1)
        .alias("name"),
      "vec",
    );
  const path = join(dir, "colors.lance");
  await colors.writeLance(path);
  const matches = readLance(path, {
    columns: ["name"],
    nearest: { column: "vec", query: [0, 0, 1], metric: "cosine", k: 2 },
  });
  for (const { name, _distance } of await matches.collect()) {
    console.log(name, (1 - _distance).toFixed(3));
  }
} finally {
  await rm(dir, { recursive: true, force: true });
}
