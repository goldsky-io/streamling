import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { isDeepStrictEqual, parseArgs as parseOptions } from "node:util";
import { CLI_PACKAGE_NAME, PLATFORM_TARGETS, validateSemver } from "./stage-packages.mjs";

const DEFAULT_REGISTRY = "https://registry.npmjs.org";

export function parseArgs(argv) {
  // A missing option value must never swallow --dry-run or --verify-only.
  const { values } = parseOptions({
    args: argv,
    options: {
      "staged-dir": { type: "string" },
      registry: { type: "string" },
      tag: { type: "string" },
      provenance: { type: "boolean", default: false },
      "dry-run": { type: "boolean", default: false },
      "verify-only": { type: "boolean", default: false },
      "wait-timeout-secs": { type: "string" },
      "poll-interval-ms": { type: "string" },
    },
  });
  const opts = {
    stagedDir: values["staged-dir"],
    registry: values.registry ?? (process.env.NPM_CONFIG_REGISTRY || DEFAULT_REGISTRY),
    tag: values.tag,
    verifyOnly: values["verify-only"],
    provenance: values.provenance,
    dryRun: values["dry-run"],
    waitTimeoutSecs: Number(values["wait-timeout-secs"] ?? 120),
    pollIntervalMs: Number(values["poll-interval-ms"] ?? 2000),
  };

  if (!opts.stagedDir) {
    throw new Error("--staged-dir is required");
  }
  if (!opts.registry) {
    throw new Error("--registry must be non-empty");
  }
  if (opts.verifyOnly && opts.dryRun) {
    throw new Error("--verify-only and --dry-run are mutually exclusive");
  }
  if (opts.tag === "") {
    throw new Error("--tag must be non-empty");
  }
  if (!Number.isFinite(opts.waitTimeoutSecs) || opts.waitTimeoutSecs < 0) {
    throw new Error(`Invalid --wait-timeout-secs: ${opts.waitTimeoutSecs}`);
  }
  if (!Number.isFinite(opts.pollIntervalMs) || opts.pollIntervalMs <= 0) {
    throw new Error(`Invalid --poll-interval-ms: ${opts.pollIntervalMs}`);
  }

  return opts;
}

export function encodePackageName(pkgName) {
  if (pkgName.startsWith("@")) {
    return `@${encodeURIComponent(pkgName.slice(1))}`;
  }
  return encodeURIComponent(pkgName);
}

export function packageMetadataUrl(registry, pkgName) {
  const base = registry.replace(/\/+$/, "");
  return `${base}/${encodePackageName(pkgName)}`;
}

async function publishedVersion(
  registry,
  pkgName,
  version,
  fetchImpl = fetch
) {
  const url = packageMetadataUrl(registry, pkgName);
  const headers = {
    Accept: "application/vnd.npm.install-v1+json, application/json",
  };
  const authToken = process.env.NODE_AUTH_TOKEN;
  if (authToken) {
    headers.Authorization = `Bearer ${authToken}`;
  }

  const res = await fetchImpl(url, { headers, signal: AbortSignal.timeout(10_000) });
  if (res.status === 404) {
    return false;
  }
  if (!res.ok) {
    throw new Error(
      `Registry check failed for ${pkgName}@${version} (${url}): HTTP ${res.status}`,
      { cause: res }
    );
  }
  const doc = await res.json();
  const metadata = doc.versions?.[version];
  return metadata && { metadata, tags: doc["dist-tags"] };
}

async function alreadyPublished(registry, pkg) {
  const published = await publishedVersion(registry, pkg.name, pkg.version);
  if (!published) return false;
  checkIntegrity(pkg, published.metadata);
  return true;
}

function checkIntegrity(pkg, published) {
  // Never link the launcher to a different binary under an existing version.
  const packed = execFileSync("npm", ["pack", "--json", "--dry-run", "--ignore-scripts"], {
    cwd: pkg.dir,
    encoding: "utf8",
    shell: process.platform === "win32",
  });
  const [{ integrity }] = JSON.parse(packed);
  if (!integrity || integrity !== published.dist?.integrity) {
    throw new Error(`Registry integrity mismatch for ${pkg.name}@${pkg.version}`);
  }
}

function checkPins(launcher, version) {
  const pins = Object.fromEntries(PLATFORM_TARGETS.map(t => [t.packageName, version]));
  if (!isDeepStrictEqual(launcher.optionalDependencies, pins)) {
    throw new Error(`Invalid optionalDependencies for ${CLI_PACKAGE_NAME}@${version}`);
  }
}

// Validate the entire set before the first irreversible write. Partial staging is for tests only.
function readStage(stagedDir) {
  const root = path.resolve(stagedDir);
  const { version, platformPackages, metaPackage } = JSON.parse(
    fs.readFileSync(path.join(root, "manifest.json"), "utf8")
  );
  validateSemver(version);
  if (!Array.isArray(platformPackages) || platformPackages.length !== PLATFORM_TARGETS.length) {
    throw new Error("Incomplete platform package set");
  }
  function checkPackage(pkg, name, binary) {
    const dir = path.join(root, "packages", name);
    if (pkg?.name !== name || pkg.version !== version || pkg.dir !== dir) {
      throw new Error(`Invalid staged manifest entry for ${name}@${version}`);
    }
    const data = JSON.parse(fs.readFileSync(path.join(dir, "package.json"), "utf8"));
    if (data.name !== name || data.version !== version ||
        !isDeepStrictEqual(data.publishConfig, { access: "public" })) {
      throw new Error(`Invalid staged package for ${name}@${version}`);
    }
    const stat = fs.lstatSync(path.join(dir, "bin", binary));
    if (!stat.isFile() || stat.size === 0) {
      throw new Error(`Invalid binary ${binary} for ${name}`);
    }
    return data;
  }
  for (const { packageName, binaryName } of PLATFORM_TARGETS) {
    checkPackage(platformPackages.find(p => p.name === packageName), packageName, binaryName);
  }
  checkPins(checkPackage(metaPackage, CLI_PACKAGE_NAME, "streamling.js"), version);
  return { version, platformPackages, metaPackage };
}

export async function waitForPackages({
  registry,
  packages,
  tag,
  timeoutMs,
  pollIntervalMs,
  fetchImpl = fetch,
  sleepImpl = (ms) => new Promise((resolve) => setTimeout(resolve, ms)),
  nowImpl = () => Date.now(),
}) {
  const pending = new Set(packages.map((p) => `${p.name}@${p.version}`));
  const byKey = new Map(packages.map((p) => [`${p.name}@${p.version}`, p]));
  const deadline = nowImpl() + timeoutMs;

  while (pending.size > 0) {
    for (const key of Array.from(pending)) {
      const pkg = byKey.get(key);
      let published;
      try {
        published = await publishedVersion(registry, pkg.name, pkg.version, fetchImpl);
      } catch (error) {
        // Retry transient reads, but surface permission and other permanent client errors.
        const status = error.cause?.status;
        if (status >= 400 && status < 500 && status !== 408 && status !== 429) {
          throw error;
        }
        continue;
      }
      if (!published || published.tags?.[tag] !== pkg.version) continue;
      const { metadata } = published;
      if (metadata.name !== pkg.name || metadata.version !== pkg.version) {
        throw new Error(`Unexpected registry metadata for ${key}`);
      }
      checkIntegrity(pkg, metadata);
      if (pkg.name === CLI_PACKAGE_NAME) checkPins(metadata, pkg.version);
      pending.delete(key);
    }

    if (pending.size === 0) {
      return;
    }
    if (nowImpl() >= deadline) {
      throw new Error(
        `Timed out waiting ${timeoutMs}ms for tag ${tag} on ${registry}: ${Array.from(
          pending
        ).join(", ")}`
      );
    }
    await sleepImpl(Math.min(pollIntervalMs, Math.max(1, deadline - nowImpl())));
  }
}

export function runNpmPublish(pkg, opts) {
  const args = [
    "publish",
    "--ignore-scripts",
    "--access",
    "public",
    "--tag",
    opts.tag,
    "--registry",
    opts.registry,
  ];
  if (opts.provenance) {
    args.push("--provenance");
  }
  if (opts.dryRun) {
    args.push("--dry-run");
  }

  const npmBin = process.platform === "win32" ? "npm.cmd" : "npm";
  const result = spawnSync(npmBin, args, {
    cwd: pkg.dir,
    stdio: "inherit",
    shell: process.platform === "win32",
  });
  if (result.error) {
    throw new Error(
      `Failed to invoke npm publish for ${pkg.name}@${pkg.version}: ${result.error.message}`
    );
  }
  if (result.status !== 0) {
    throw new Error(
      `npm publish failed for ${pkg.name}@${pkg.version} with exit code ${result.status}`
    );
  }
}

export async function publishPackages(opts, deps = {}) {
  const {
    checkExists = alreadyPublished,
    waitForAll = waitForPackages,
    publishOne = runNpmPublish,
    stdout = process.stdout,
  } = deps;

  const { version, platformPackages, metaPackage } = readStage(opts.stagedDir);
  const prerelease = version.includes("-");
  const tag = opts.tag ?? (prerelease ? "next" : "latest");
  if (prerelease && tag === "latest") {
    throw new Error("Refusing to publish a prerelease under latest");
  }

  const existing = new Set();
  if (!opts.verifyOnly) {
    // An existing version with different contents must stop even a partial retry.
    for (const pkg of [...platformPackages, metaPackage]) {
      if (await checkExists(opts.registry, pkg)) existing.add(pkg.name);
    }
  }

  for (const packages of [platformPackages, [metaPackage]]) {
    if (!opts.verifyOnly) {
      for (const pkg of packages) {
        if (existing.has(pkg.name)) {
          stdout.write(`Skipping ${pkg.name}@${version}: already published.\n`);
          continue;
        }
        stdout.write(`${opts.dryRun ? "Dry run" : "Publishing"} ${pkg.name}@${version} (${tag})\n`);
        publishOne(pkg, { ...opts, tag });
      }
    }
    if (!opts.dryRun) {
      await waitForAll({
        registry: opts.registry,
        packages,
        tag,
        timeoutMs: opts.waitTimeoutSecs * 1000,
        pollIntervalMs: opts.pollIntervalMs,
      });
      stdout.write(`Verified ${packages.length} package(s) at ${version} (${tag}).\n`);
    }
  }
}

const isEntrypoint =
  typeof process.argv[1] === "string" &&
  import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;

if (isEntrypoint) {
  try {
    const opts = parseArgs(process.argv.slice(2));
    await publishPackages(opts);
  } catch (err) {
    process.stderr.write(`publish-packages error: ${err.message}\n`);
    process.exit(1);
  }
}
