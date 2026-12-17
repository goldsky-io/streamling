import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath, pathToFileURL } from "node:url";

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);
const REPO_ROOT = path.resolve(__dirname, "..", "..");

export const LICENSE_SPDX = "FSL-1.1-ALv2";
export const CLI_PACKAGE_NAME = "@streamling/cli";

// Strict semver without build metadata (npm rejects `+build` in package versions).
const NPM_SEMVER_RE =
  /^(0|[1-9]\d*)\.(0|[1-9]\d*)\.(0|[1-9]\d*)(?:-[0-9A-Za-z-]+(?:\.[0-9A-Za-z-]+)*)?$/;

export const PLATFORM_TARGETS = Object.freeze([
  {
    artifactKey: "linux-x86_64",
    packageName: "@streamling/cli-linux-x64",
    shortName: "cli-linux-x64",
    os: ["linux"],
    cpu: ["x64"],
    libc: ["glibc"],
    binaryName: "streamling",
    executable: true,
  },
  {
    artifactKey: "linux-aarch64",
    packageName: "@streamling/cli-linux-arm64",
    shortName: "cli-linux-arm64",
    os: ["linux"],
    cpu: ["arm64"],
    libc: ["glibc"],
    binaryName: "streamling",
    executable: true,
  },
  {
    artifactKey: "darwin-x86_64",
    packageName: "@streamling/cli-darwin-x64",
    shortName: "cli-darwin-x64",
    os: ["darwin"],
    cpu: ["x64"],
    binaryName: "streamling",
    executable: true,
  },
  {
    artifactKey: "darwin-aarch64",
    packageName: "@streamling/cli-darwin-arm64",
    shortName: "cli-darwin-arm64",
    os: ["darwin"],
    cpu: ["arm64"],
    binaryName: "streamling",
    executable: true,
  },
  {
    artifactKey: "windows-x86_64",
    packageName: "@streamling/cli-win32-x64",
    shortName: "cli-win32-x64",
    os: ["win32"],
    cpu: ["x64"],
    binaryName: "streamling.exe",
    executable: false,
  },
]);

export function parseArgs(argv) {
  const opts = {
    version: "",
    artifactsDir: "",
    outDir: "",
    allowPartial: false,
    licenseFile: path.join(REPO_ROOT, "LICENSE.txt"),
    cliSourceDir: path.join(REPO_ROOT, "npm", "cli"),
  };

  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === "--allow-partial") {
      opts.allowPartial = true;
    } else if (arg === "--version") {
      opts.version = argv[++i] ?? "";
    } else if (arg === "--release-dir") {
      opts.releaseDir = argv[++i] ?? "";
    } else if (arg === "--artifacts-dir") {
      opts.artifactsDir = argv[++i] ?? "";
    } else if (arg === "--out-dir") {
      opts.outDir = argv[++i] ?? "";
    } else if (arg === "--license-file") {
      opts.licenseFile = argv[++i] ?? "";
    } else if (arg === "--cli-source-dir") {
      opts.cliSourceDir = argv[++i] ?? "";
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }

  if (!opts.version) {
    throw new Error("--version is required");
  }
  if (Boolean(opts.artifactsDir) === Boolean(opts.releaseDir)) {
    throw new Error("Specify exactly one of --artifacts-dir or --release-dir");
  }
  if (!opts.outDir) {
    throw new Error("--out-dir is required");
  }
  return opts;
}

export function validateSemver(version) {
  if (typeof version !== "string" || !NPM_SEMVER_RE.test(version)) {
    throw new Error(
      `Invalid npm package version '${version}': expected strict semver (X.Y.Z or X.Y.Z-prerelease without leading 'v')`
    );
  }
}

function commonMetadata() {
  const repo = process.env.GITHUB_REPOSITORY;
  const url = `https://github.com/${repo}`;
  return {
    license: LICENSE_SPDX,
    ...(repo && {
      repository: { type: "git", url: `git+${url}.git` },
      homepage: url,
    }),
    publishConfig: {
      access: "public",
    },
  };
}

// A skipped or expired Actions run can be recovered from the original GitHub release.
function verifyRelease(dir, version) {
  const repo = process.env.GITHUB_REPOSITORY;
  const release = JSON.parse(fs.readFileSync(path.join(dir, "release.json"), "utf8"));
  if (!repo || release.draft || release.tag_name !== `v${version}` ||
      release.html_url !== `https://github.com/${repo}/releases/tag/v${version}`) {
    throw new Error(`Expected published release tag v${version} for GITHUB_REPOSITORY`);
  }

  // Verify the whole set before creating the stage or extracting a single archive.
  const archives = new Map();
  for (const { artifactKey, binaryName } of PLATFORM_TARGETS) {
    const extension = binaryName.endsWith(".exe") ? "zip" : "tar.gz";
    const name = `streamling-${artifactKey}.${extension}`;
    const file = path.resolve(dir, name);
    const asset = release.assets.find(a => a.name === name);
    const digest = createHash("sha256").update(fs.readFileSync(file)).digest("hex");
    if (asset?.digest !== `sha256:${digest}`) {
      throw new Error(`Missing or mismatched release digest for ${name}`);
    }
    archives.set(artifactKey, file);
  }
  return archives;
}

function extractBinary(archive, name, destination) {
  // Stream just the expected member into a new file, ignoring paths and permissions in the archive.
  const fd = fs.openSync(destination, "wx");
  try {
    const stdio = ["ignore", fd, "pipe"];
    if (archive.endsWith(".zip")) {
      execFileSync("unzip", ["-p", archive, name], { stdio });
    } else {
      execFileSync("tar", ["-xOzf", archive, name], { stdio });
    }
  } finally {
    fs.closeSync(fd);
  }
}

export function stagePackages(opts) {
  validateSemver(opts.version);

  if (opts.releaseDir && opts.allowPartial) {
    throw new Error("--allow-partial is only available for local build artifacts");
  }
  const archives = opts.releaseDir && verifyRelease(opts.releaseDir, opts.version);
  const outDir = path.resolve(opts.outDir);
  const licenseFile = path.resolve(
    opts.licenseFile ?? path.join(REPO_ROOT, "LICENSE.txt")
  );
  const cliSourceDir = path.resolve(
    opts.cliSourceDir ?? path.join(REPO_ROOT, "npm", "cli")
  );

  if (!fs.existsSync(licenseFile)) {
    throw new Error(`License file not found: ${licenseFile}`);
  }
  const launcherSrc = path.join(cliSourceDir, "bin", "streamling.js");
  const readmeSrc = path.join(cliSourceDir, "README.md");
  if (!fs.existsSync(launcherSrc)) {
    throw new Error(`CLI launcher not found: ${launcherSrc}`);
  }
  if (!fs.existsSync(readmeSrc)) {
    throw new Error(`CLI README not found: ${readmeSrc}`);
  }

  const packagesRoot = path.join(outDir, "packages");
  if (fs.existsSync(outDir) && fs.readdirSync(outDir).length > 0) {
    throw new Error(`Staging directory is not empty: ${outDir}`);
  }
  fs.mkdirSync(packagesRoot, { recursive: true });

  const stagedPlatforms = [];
  const missingArtifacts = [];

  for (const target of PLATFORM_TARGETS) {
    const archive = archives?.get(target.artifactKey);
    const source = archive ?? path.resolve(
      opts.artifactsDir, `release-binary-${target.artifactKey}`, target.binaryName
    );
    if (!fs.existsSync(source)) {
      if (!opts.allowPartial) missingArtifacts.push(source);
      continue;
    }
    const stat = fs.statSync(source);
    if (!stat.isFile() || stat.size === 0) {
      throw new Error(`Artifact binary is empty or not a regular file: ${source}`);
    }

    const pkgDir = path.join(packagesRoot, "@streamling", target.shortName);
    const binDir = path.join(pkgDir, "bin");
    fs.mkdirSync(binDir, { recursive: true });

    const destBinary = path.join(binDir, target.binaryName);
    if (archive) {
      extractBinary(archive, target.binaryName, destBinary);
      if (!fs.statSync(destBinary).size) throw new Error(`Empty binary in ${archive}`);
    } else {
      fs.copyFileSync(source, destBinary);
    }
    if (target.executable) {
      fs.chmodSync(destBinary, 0o755);
    }

    fs.copyFileSync(licenseFile, path.join(pkgDir, "LICENSE.txt"));
    fs.writeFileSync(
      path.join(pkgDir, "README.md"),
      `# ${target.packageName}\n\nPlatform binary package (${target.os[0]}/${target.cpu[0]}) for \`${CLI_PACKAGE_NAME}\`.\nInstall \`${CLI_PACKAGE_NAME}\` instead of installing this package directly.\n`
    );

    const pkgManifest = {
      name: target.packageName,
      version: opts.version,
      description: `Streamling native CLI binary for ${target.os[0]}/${target.cpu[0]}${
        target.libc ? ` (${target.libc.join(", ")})` : ""
      }`,
      ...commonMetadata(),
      os: target.os,
      cpu: target.cpu,
      ...(target.libc ? { libc: target.libc } : {}),
      files: ["bin/", "LICENSE.txt", "README.md"],
    };
    fs.writeFileSync(
      path.join(pkgDir, "package.json"),
      `${JSON.stringify(pkgManifest, null, 2)}\n`
    );

    stagedPlatforms.push({
      name: target.packageName,
      version: opts.version,
      dir: pkgDir,
      artifactKey: target.artifactKey,
    });
  }

  if (missingArtifacts.length > 0) {
    throw new Error(
      `Missing release artifacts (pass --allow-partial to override):\n- ${missingArtifacts.join(
        "\n- "
      )}`
    );
  }
  if (stagedPlatforms.length === 0) {
    throw new Error(
      `No release artifacts found under ${opts.artifactsDir} (expected release-binary-<os>-<arch>/*)`
    );
  }

  const cliPkgDir = path.join(packagesRoot, "@streamling", "cli");
  const cliBinDir = path.join(cliPkgDir, "bin");
  fs.mkdirSync(cliBinDir, { recursive: true });

  const destLauncher = path.join(cliBinDir, "streamling.js");
  fs.copyFileSync(launcherSrc, destLauncher);
  fs.chmodSync(destLauncher, 0o755);
  fs.copyFileSync(licenseFile, path.join(cliPkgDir, "LICENSE.txt"));
  fs.copyFileSync(readmeSrc, path.join(cliPkgDir, "README.md"));

  const optionalDependencies = {};
  for (const target of PLATFORM_TARGETS) {
    optionalDependencies[target.packageName] = opts.version;
  }

  const cliPkgManifest = {
    name: CLI_PACKAGE_NAME,
    version: opts.version,
    description: "Streamling CLI binary launcher",
    ...commonMetadata(),
    bin: {
      streamling: "bin/streamling.js",
    },
    preferUnplugged: true,
    engines: {
      node: ">=18",
    },
    files: ["bin/", "LICENSE.txt", "README.md"],
    optionalDependencies,
  };
  fs.writeFileSync(
    path.join(cliPkgDir, "package.json"),
    `${JSON.stringify(cliPkgManifest, null, 2)}\n`
  );

  const manifest = {
    version: opts.version,
    packagesRoot,
    platformPackages: stagedPlatforms,
    metaPackage: {
      name: CLI_PACKAGE_NAME,
      version: opts.version,
      dir: cliPkgDir,
    },
  };
  const manifestPath = path.join(outDir, "manifest.json");
  fs.writeFileSync(manifestPath, `${JSON.stringify(manifest, null, 2)}\n`);
  return manifest;
}

const isEntrypoint =
  typeof process.argv[1] === "string" &&
  import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;

if (isEntrypoint) {
  try {
    const opts = parseArgs(process.argv.slice(2));
    const manifest = stagePackages(opts);
    process.stdout.write(
      `Staged ${manifest.platformPackages.length} platform packages + ${manifest.metaPackage.name}@${manifest.version} in ${opts.outDir}\n`
    );
  } catch (err) {
    process.stderr.write(`stage-packages error: ${err.message}\n`);
    process.exit(1);
  }
}
