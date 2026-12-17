import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { CLI_PACKAGE_NAME, validateSemver } from "./stage-packages.mjs";

const [stage, version] = process.argv.slice(2);
validateSemver(version);
const packages = path.resolve(stage, "packages");
const launcher = path.join(packages, CLI_PACKAGE_NAME, "bin", "streamling.js");
const cwd = fs.mkdtempSync(path.join(os.tmpdir(), "streamling-npm-smoke-"));

function run(...args) {
  // Test the staged binary with only its own config, regardless of the operator's environment.
  const result = spawnSync(process.execPath, [launcher, ...args], {
    cwd,
    env: { PATH: process.env.PATH, NODE_PATH: packages, RUST_LOG: "info" },
    encoding: "utf8",
    timeout: 30_000,
  });
  if (result.error) throw result.error;
  assert.equal(result.status, 0, `streamling ${args.join(" ")} failed\n${result.stderr}`);
  return result;
}

try {
  assert.equal(run("--version").stdout.trim(), `streamling ${version}`);
  run("--help");
  run("plugin", "--help");
  run("init", "--help");
  run("init");
  assert.equal(JSON.parse(run("pipeline.yaml", "--validate").stdout).is_valid, true);
  const { stderr } = run("pipeline.yaml");
  const amounts = [...stderr.matchAll(/"amount":\s*(\d+)/g)].map(m => Number(m[1]));
  assert.deepEqual(amounts, [1500, 2500]);
  console.log(`Verified streamling ${version}, plugin commands and quickstart output.`);
} finally {
  fs.rmSync(cwd, { recursive: true, force: true });
}
