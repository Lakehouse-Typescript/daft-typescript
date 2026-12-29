import { execFileSync } from "node:child_process";
import { copyFile, mkdtemp, rm, writeFile, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { resolve, join } from "node:path";
import assert from "node:assert/strict";

const dir = await mkdtemp(join(tmpdir(), "daft-consumer-"));
function run(command, args, cwd = dir) {
  return execFileSync(command, args, {
    cwd,
    encoding: "utf8",
    stdio: ["ignore", "pipe", "inherit"],
  }).trim();
}
try {
  const name = run(
    "npm",
    ["pack", "--pack-destination", dir, "--silent"],
    process.cwd(),
  )
    .split("\n")
    .at(-1);
  await writeFile(
    join(dir, "package.json"),
    JSON.stringify({ private: true, type: "module" }),
  );
  run("npm", [
    "install",
    "--offline",
    "--no-audit",
    "--no-fund",
    "--ignore-scripts",
    join(dir, name),
    "@types/node@>=22.15",
  ]);
  const file = join(
    dir,
    "node_modules",
    "daft-typescript",
    "examples",
    "search.mjs",
  );
  const lines = run(process.execPath, [file]).split("\n");
  assert.deepEqual(
    lines.map((line) => line.split(" ")[0]),
    ["ocean", "sky"],
  );
  const types = await readFile("test/types.ts", "utf8");
  await writeFile(join(dir, "consumer.ts"), types);
  run(resolve("node_modules/.bin/tsc"), [
    "--strict",
    "--target",
    "ES2023",
    "--module",
    "NodeNext",
    "--types",
    "node",
    "--noEmit",
    "consumer.ts",
  ]);
  await writeFile(
    join(dir, "documents.mjs"),
    `
import assert from "node:assert/strict";
import { fromRows, decodeDocument } from "daft-typescript";

assert.throws(() => import.meta.resolve("unpdf"), { code: "ERR_MODULE_NOT_FOUND" });
const read = (data) => fromRows([{ data }]).select(decodeDocument("data")).collect();
const [row] = await read("<p>Plain text</p>");
assert.equal(row.data.text, "Plain text");
await assert.rejects(read("%PDF-1.4"), /npm install unpdf/);
`,
  );
  run(process.execPath, ["documents.mjs"]);
  const pkg = JSON.parse(await readFile("package.json", "utf8"));
  run("npm", [
    "install",
    "--offline",
    "--no-audit",
    "--no-fund",
    "--ignore-scripts",
    "unpdf@" + pkg.peerDependencies.unpdf,
  ]);
  await copyFile("test/pdf.test.mjs", join(dir, "pdf.test.mjs"));
  run(process.execPath, ["--test", "pdf.test.mjs"]);
  console.log(
    `Installed ${name} offline, compiled a strict TypeScript consumer, verified PNG → tensor → Lance search and tested the optional PDF reader.`,
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
