import { execFileSync, spawnSync } from "node:child_process";
import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

const DEFAULT_REGISTRY = "https://registry.npmjs.org";

export function parseArgs(argv) {
  const opts = {
    stagedDir: "",
    registry: process.env.NPM_CONFIG_REGISTRY || DEFAULT_REGISTRY,
    tag: "latest",
    provenance: false,
    dryRun: false,
    waitTimeoutSecs: 120,
    pollIntervalMs: 2000,
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--staged-dir") {
      opts.stagedDir = argv[++i] ?? "";
    } else if (arg === "--registry") {
      opts.registry = argv[++i] ?? "";
    } else if (arg === "--tag") {
      opts.tag = argv[++i] ?? "";
    } else if (arg === "--provenance") {
      opts.provenance = true;
    } else if (arg === "--dry-run") {
      opts.dryRun = true;
    } else if (arg === "--wait-timeout-secs") {
      opts.waitTimeoutSecs = Number(argv[++i]);
    } else if (arg === "--poll-interval-ms") {
      opts.pollIntervalMs = Number(argv[++i]);
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  if (!opts.stagedDir) {
    throw new Error("--staged-dir is required");
  }
  if (!opts.registry) {
    throw new Error("--registry must be non-empty");
  }
  if (!opts.tag) {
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
      `Registry check failed for ${pkgName}@${version} (${url}): HTTP ${res.status}`
    );
  }
  const doc = await res.json();
  return doc.versions?.[version];
}

async function alreadyPublished(registry, pkg) {
  const published = await publishedVersion(registry, pkg.name, pkg.version);
  if (!published) return false;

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
  return true;
}

export async function waitForPlatformPackages({
  registry,
  packages,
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
      try {
        const exists = await publishedVersion(
          registry,
          pkg.name,
          pkg.version,
          fetchImpl
        );
        if (exists) {
          pending.delete(key);
        }
      } catch {
        // Treat transient registry read errors during propagation wait as still pending.
      }
    }

    if (pending.size === 0) {
      return;
    }
    if (nowImpl() >= deadline) {
      throw new Error(
        `Timed out waiting ${timeoutMs}ms for published platform packages to become visible on ${registry}: ${Array.from(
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
    waitForAll = waitForPlatformPackages,
    publishOne = runNpmPublish,
    stdout = process.stdout,
  } = deps;

  const manifestPath = path.join(path.resolve(opts.stagedDir), "manifest.json");
  if (!fs.existsSync(manifestPath)) {
    throw new Error(`Staged manifest not found: ${manifestPath}`);
  }
  const manifest = JSON.parse(fs.readFileSync(manifestPath, "utf8"));
  const platformPackages = Array.isArray(manifest.platformPackages)
    ? manifest.platformPackages
    : [];
  const metaPackage = manifest.metaPackage;

  if (platformPackages.length === 0 || !metaPackage) {
    throw new Error(`Invalid manifest in ${manifestPath}`);
  }

  for (const pkg of platformPackages) {
    if (await checkExists(opts.registry, pkg)) {
      stdout.write(`Skipping ${pkg.name}@${pkg.version}: already published.\n`);
      continue;
    }
    stdout.write(`Publishing ${pkg.name}@${pkg.version}...\n`);
    publishOne(pkg, opts);
  }

  if (!opts.dryRun) {
    stdout.write(
      `Waiting for ${platformPackages.length} platform packages to propagate on ${opts.registry}...\n`
    );
    await waitForAll({
      registry: opts.registry,
      packages: platformPackages,
      timeoutMs: opts.waitTimeoutSecs * 1000,
      pollIntervalMs: opts.pollIntervalMs,
    });
  }

  if (await checkExists(opts.registry, metaPackage)) {
    stdout.write(
      `Skipping ${metaPackage.name}@${metaPackage.version}: already published.\n`
    );
  } else {
    stdout.write(`Publishing ${metaPackage.name}@${metaPackage.version}...\n`);
    publishOne(metaPackage, opts);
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
