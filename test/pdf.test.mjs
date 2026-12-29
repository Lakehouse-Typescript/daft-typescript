import { test } from "node:test";
import assert from "node:assert/strict";
import { decodeDocument, fromRows } from "daft-typescript";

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
