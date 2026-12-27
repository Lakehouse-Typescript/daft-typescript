import { execFileSync } from "node:child_process";
import { mkdtemp, rm, writeFile, readFile } from "node:fs/promises";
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
  console.log(
    `Installed ${name} offline, compiled a strict TypeScript consumer and verified PNG → tensor → Lance search.`,
  );
} finally {
  await rm(dir, { recursive: true, force: true });
}
