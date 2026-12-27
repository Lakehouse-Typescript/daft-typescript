import {
  col,
  decodeDocument,
  fromColumns,
  embedText,
  cosineSimilarity,
} from "daft-typescript";

// A small bag-of-words model makes the retrieval example fully reproducible.
const vocabulary = ["audio", "image", "pixel", "sample", "frame", "document"];
function vector(text) {
  const words = text.toLowerCase().match(/\p{Letter}+/gu) ?? [];
  return vocabulary.map((term) => words.filter((word) => word === term).length);
}
const source = fromColumns({
  title: ["Camera", "Microphone", "Scanner"],
  page: [
    "<p>Each image frame contains pixel values.</p>",
    "<p>An audio sample records amplitude.</p>",
    "<p>Read each document page.</p>",
  ],
});
const query = vector("image pixel");
const matches = source
  .withColumn(
    "text",
    decodeDocument("page", { format: "html" }).document.text(),
  )
  .withColumn(
    "vec",
    embedText("text", (texts) => texts.map(vector), {
      dimensions: vocabulary.length,
    }),
  )
  .withColumn("score", cosineSimilarity("vec", query))
  .select("title", "score", col("text").str.slice(0, 40).alias("excerpt"))
  .sort("score", { desc: true, nullsFirst: false })
  .limit(1);
const [best] = await matches.collect();
console.log(best.title, best.score.toFixed(3), best.excerpt);
