#!/usr/bin/env node

import { spawn, spawnSync } from "node:child_process";
import { createHash, randomUUID } from "node:crypto";
import {
  copyFileSync,
  createWriteStream,
  existsSync,
  mkdirSync,
  readFileSync,
  readlinkSync,
  renameSync,
  lstatSync,
  writeFileSync,
} from "node:fs";
import path from "node:path";
import { finished } from "node:stream/promises";
import { fileURLToPath, pathToFileURL } from "node:url";

const SCHEMA_VERSION = 1;
const TRUST_LEVELS = new Set(["observed", "codified", "one-shot", "routine"]);
const REQUIRED_FULL_GATES = Object.freeze([
  "trust-test",
  "diff-check",
  "format",
  "openapi",
  "clippy",
  "rust-tests",
  "build",
  "http-acceptance",
  "ws-contract",
  "browser-acceptance",
  "security-boundary",
  "capture-run",
]);

function digest(value) {
  return createHash("sha256").update(value).digest("hex");
}

function fileDigest(file) {
  const stat = lstatSync(file);
  return digest(stat.isSymbolicLink() ? readlinkSync(file) : readFileSync(file));
}

function readJson(file) {
  return JSON.parse(readFileSync(file, "utf8"));
}

function safeRelative(value, label) {
  if (
    typeof value !== "string" ||
    value.length === 0 ||
    path.isAbsolute(value) ||
    value.split(/[\\/]/).includes("..")
  ) {
    throw new Error(`${label} must be a safe relative path: ${value}`);
  }
  return value.replaceAll("\\", "/").replace(/^\.\//, "");
}

export function validatePolicy(policy) {
  if (policy?.version !== SCHEMA_VERSION) throw new Error("unsupported trust policy version");
  if (!policy.gates || !policy.profiles || !Array.isArray(policy.rules)) {
    throw new Error("trust policy requires gates, profiles and rules");
  }
  for (const [id, gate] of Object.entries(policy.gates)) {
    if (!Array.isArray(gate.command) || gate.command.length === 0) {
      throw new Error(`gate ${id} requires a command`);
    }
    if (!gate.description) throw new Error(`gate ${id} requires a description`);
    if (!Number.isInteger(gate.timeout_ms) || gate.timeout_ms <= 0) {
      throw new Error(`gate ${id} requires a positive timeout_ms`);
    }
    for (const artifact of gate.artifacts ?? []) safeRelative(artifact, `gate ${id} artifact`);
    if (gate.stdout_matches) safeRelative(gate.stdout_matches, `gate ${id} stdout_matches`);
  }
  for (const [id, gates] of Object.entries(policy.profiles)) {
    if (!Array.isArray(gates) || gates.length === 0 || new Set(gates).size !== gates.length) {
      throw new Error(`profile ${id} must contain unique gates`);
    }
    for (const gate of gates) {
      if (!policy.gates[gate]) throw new Error(`profile ${id} references unknown gate ${gate}`);
    }
  }
  if (
    policy.profiles.full &&
    JSON.stringify(policy.profiles.full) !== JSON.stringify(REQUIRED_FULL_GATES)
  ) {
    throw new Error(`full profile must contain exactly: ${REQUIRED_FULL_GATES.join(", ")}`);
  }
  const requirements = policy.manual_requirements ?? {};
  for (const rule of [...policy.rules, policy.fallback]) {
    if (!rule || !Array.isArray(rule.profiles) || rule.profiles.length === 0) {
      throw new Error("every dispatch rule requires profiles");
    }
    for (const profile of rule.profiles) {
      if (!policy.profiles[profile]) throw new Error(`rule references unknown profile ${profile}`);
    }
    for (const requirement of rule.manual ?? []) {
      if (!requirements[requirement]) throw new Error(`unknown manual requirement ${requirement}`);
    }
    if (rule !== policy.fallback && (!Array.isArray(rule.paths) || rule.paths.length === 0)) {
      throw new Error("non-fallback dispatch rules require paths");
    }
  }
  if (!policy.fallback) throw new Error("trust policy requires a fallback rule");
  return policy;
}

export function validateRegistry(registry) {
  if (registry?.version !== SCHEMA_VERSION || !Array.isArray(registry.workflows)) {
    throw new Error("unsupported trust registry");
  }
  const ids = new Set();
  for (const workflow of registry.workflows) {
    if (!workflow.id || ids.has(workflow.id)) throw new Error("workflow ids must be unique");
    ids.add(workflow.id);
    if (!TRUST_LEVELS.has(workflow.level)) throw new Error(`invalid trust level for ${workflow.id}`);
    if (!workflow.scope || !Array.isArray(workflow.proof) || workflow.proof.length === 0) {
      throw new Error(`workflow ${workflow.id} requires scope and proof`);
    }
    if (workflow.level === "routine") {
      if (workflow.routine !== true || !workflow.approval?.by || !workflow.approval?.on) {
        throw new Error(`routine workflow ${workflow.id} requires explicit approval`);
      }
      if (!Array.isArray(workflow.stop_conditions) || workflow.stop_conditions.length === 0) {
        throw new Error(`routine workflow ${workflow.id} requires stop conditions`);
      }
    }
  }
  return registry;
}

export function loadPolicy(root) {
  return validatePolicy(readJson(path.join(root, ".agents/trust-policy.json")));
}

export function loadRegistry(root) {
  return validateRegistry(readJson(path.join(root, ".agents/trust-registry.json")));
}

function expandProfiles(policy, profiles) {
  const gates = [];
  for (const profile of profiles) {
    for (const gate of policy.profiles[profile]) {
      if (!gates.includes(gate)) gates.push(gate);
    }
  }
  return gates;
}

export function buildPlan(policy, inputPaths) {
  validatePolicy(policy);
  if (!Array.isArray(inputPaths) || inputPaths.length === 0) {
    throw new Error("at least one changed path is required");
  }
  const paths = [...new Set(inputPaths.map((value) => safeRelative(value, "changed path")))].sort();
  const gateIds = [];
  const manualIds = [];
  for (const changedPath of paths) {
    const rule = policy.rules.find((candidate) =>
      candidate.paths.some((prefix) => changedPath.startsWith(prefix)),
    ) ?? policy.fallback;
    for (const gate of expandProfiles(policy, rule.profiles)) {
      if (!gateIds.includes(gate)) gateIds.push(gate);
    }
    for (const requirement of rule.manual ?? []) {
      if (!manualIds.includes(requirement)) manualIds.push(requirement);
    }
  }
  return {
    version: SCHEMA_VERSION,
    paths,
    gates: gateIds.map((id) => ({ id, ...policy.gates[id] })),
    manual_requirements: manualIds.map((id) => ({
      id,
      reason: policy.manual_requirements[id],
    })),
    independent_review: manualIds.includes("independent-review"),
  };
}

function git(root, args, options = {}) {
  const result = spawnSync("git", args, {
    cwd: root,
    encoding: options.text === false ? null : "utf8",
    maxBuffer: 128 * 1024 * 1024,
  });
  if (result.error || result.status !== 0) {
    const stderr = result.stderr?.toString() ?? result.error?.message;
    throw new Error(`git ${args.join(" ")} failed: ${stderr}`);
  }
  return result.stdout;
}

export function changedPaths(root) {
  const tracked = git(root, ["diff", "--name-only", "--no-renames", "-z", "HEAD"])
    .split("\0")
    .filter(Boolean);
  const staged = git(root, ["diff", "--cached", "--name-only", "--no-renames", "-z", "HEAD"])
    .split("\0")
    .filter(Boolean);
  const untracked = git(root, ["ls-files", "--others", "--exclude-standard", "-z"])
    .split("\0")
    .filter(Boolean);
  return [...new Set([...tracked, ...staged, ...untracked])].sort();
}

function diffCheck(root, args) {
  const result = spawnSync("git", args, { cwd: root, encoding: "utf8" });
  if (result.status === 0) return [];
  const output = `${result.stdout ?? ""}${result.stderr ?? ""}`.trim();
  return [output || `git ${args.join(" ")} failed with status ${result.status}`];
}

export function checkPatch(root, base = process.env.VOICELIVE_TRUST_BASE) {
  const errors = [];
  if (base && !/^0+$/.test(base)) {
    if (!/^[0-9a-f]{40}$/i.test(base)) {
      throw new Error("VOICELIVE_TRUST_BASE must be a full commit SHA or all zeros");
    }
    const mergeBase = git(root, ["merge-base", base, "HEAD"]).trim();
    errors.push(...diffCheck(root, ["diff", "--check", mergeBase, "HEAD"]));
  }
  errors.push(...diffCheck(root, ["diff", "--check", "HEAD"]));
  errors.push(...diffCheck(root, ["diff", "--cached", "--check", "HEAD"]));
  const untracked = git(root, ["ls-files", "--others", "--exclude-standard", "-z"])
    .split("\0")
    .filter(Boolean)
    .sort();
  for (const relative of untracked) {
    const file = path.join(root, relative);
    if (!lstatSync(file).isFile()) continue;
    const contents = readFileSync(file);
    if (contents.includes(0)) continue;
    const lines = contents.toString("utf8").split("\n");
    lines.forEach((rawLine, index) => {
      const line = rawLine.replace(/\r$/, "");
      if (/[ \t]+$/.test(line)) errors.push(`${relative}:${index + 1}: trailing whitespace`);
      if (/^(?:<{7}|={7}|>{7}|\|{7})(?:\s|$)/.test(line)) {
        errors.push(`${relative}:${index + 1}: conflict marker`);
      }
    });
  }
  return errors;
}

export function worktreeFingerprint(root) {
  const head = git(root, ["rev-parse", "HEAD"]).trim();
  const entries = changedPaths(root).map((relative) => {
    const file = path.join(root, relative);
    let stat;
    try {
      stat = lstatSync(file);
    } catch (error) {
      if (error.code === "ENOENT") return { path: relative, present: false };
      throw error;
    }
    const type = stat.isSymbolicLink() ? "symlink" : stat.isFile() ? "file" : "other";
    return {
      path: relative,
      present: true,
      sha256: type === "other" ? null : fileDigest(file),
      mode: (stat.mode & 0o777).toString(8),
      type,
    };
  });
  if (git(root, ["ls-files", "-u", "-z"]).length > 0) {
    throw new Error("cannot fingerprint an unresolved merge index");
  }
  const worktreeOnlyPaths = new Set(
    git(root, ["diff", "--name-only", "--no-renames", "-z"]).split("\0").filter(Boolean),
  );
  const indexOnlyPaths = git(root, ["diff", "--cached", "--name-only", "--no-renames", "-z", "HEAD"])
    .split("\0")
    .filter((relative) => worktreeOnlyPaths.has(relative))
    .sort();
  const pathspec = indexOnlyPaths.length ? ["--", ...indexOnlyPaths] : [];
  const indexWorktreePatch = indexOnlyPaths.length
    ? git(root, ["diff", "--binary", "--no-renames", "--no-ext-diff", ...pathspec], { text: false })
    : Buffer.alloc(0);
  const cachedPatch = indexOnlyPaths.length
    ? git(root, ["diff", "--cached", "--binary", "--no-renames", "--no-ext-diff", "HEAD", ...pathspec], {
        text: false,
      })
    : Buffer.alloc(0);
  const indexDivergent = indexOnlyPaths.length > 0;
  const hash = createHash("sha256");
  hash.update(head);
  for (const entry of entries) {
    hash.update("\0entry\0");
    hash.update(JSON.stringify(entry));
  }
  if (indexDivergent) {
    hash.update("\0index-worktree\0");
    hash.update(indexWorktreePatch);
    hash.update("\0head-index\0");
    hash.update(cachedPatch);
  }
  return {
    head,
    digest: hash.digest("hex"),
    dirty: entries.length > 0 || indexDivergent,
    index_divergent: indexDivergent,
    entries,
  };
}

function writeJsonAtomic(file, value) {
  const temporary = `${file}.${process.pid}.tmp`;
  writeFileSync(temporary, `${JSON.stringify(value, null, 2)}\n`, { mode: 0o600 });
  renameSync(temporary, file);
}

function killProcessTree(child, signal) {
  if (!child.pid) return;
  try {
    if (process.platform === "win32") child.kill(signal);
    else process.kill(-child.pid, signal);
  } catch (error) {
    if (error.code !== "ESRCH") throw error;
  }
}

function runCommand(root, runDir, gate) {
  const stdoutName = `${gate.id}.stdout.log`;
  const stderrName = `${gate.id}.stderr.log`;
  const stdoutPath = path.join(runDir, stdoutName);
  const stderrPath = path.join(runDir, stderrName);
  const stdoutStream = createWriteStream(stdoutPath, { mode: 0o600 });
  const stderrStream = createWriteStream(stderrPath, { mode: 0o600 });
  const stdoutChunks = [];
  const started = Date.now();

  return new Promise((resolve) => {
    const child = spawn(gate.command[0], gate.command.slice(1), {
      cwd: root,
      env: { ...process.env, VOICELIVE_TRUST_RUN_DIR: runDir },
      stdio: ["ignore", "pipe", "pipe"],
      detached: process.platform !== "win32",
    });
    let spawnError = null;
    let timedOut = false;
    let killTimer = null;
    const timer = setTimeout(() => {
      timedOut = true;
      killProcessTree(child, "SIGTERM");
      killTimer = setTimeout(() => killProcessTree(child, "SIGKILL"), 5000);
      killTimer.unref();
    }, gate.timeout_ms);

    child.stdout.on("data", (chunk) => {
      stdoutStream.write(chunk);
      stdoutChunks.push(chunk);
      if (!gate.stdout_matches) process.stdout.write(chunk);
    });
    child.stderr.on("data", (chunk) => {
      stderrStream.write(chunk);
      process.stderr.write(chunk);
    });
    child.on("error", (error) => {
      spawnError = error;
    });
    child.on("close", (exitCode, signal) => {
      clearTimeout(timer);
      if (killTimer) clearTimeout(killTimer);
      stdoutStream.end();
      stderrStream.end();
      const complete = (streamError) => resolve({
        exitCode,
        signal,
        spawnError: spawnError ?? streamError,
        timedOut,
        stdout: Buffer.concat(stdoutChunks),
        stdoutName,
        stderrName,
        started,
      });
      Promise.all([finished(stdoutStream), finished(stderrStream)]).then(
        () => complete(null),
        complete,
      );
    });
  });
}

function collectArtifacts(root, runDir, gate) {
  const collected = [];
  const missing = [];
  for (const relative of gate.artifacts ?? []) {
    const source = path.join(root, relative);
    if (!existsSync(source)) {
      missing.push(relative);
      continue;
    }
    const destinationRelative = path.posix.join("artifacts", gate.id, relative);
    const destination = path.join(runDir, destinationRelative);
    mkdirSync(path.dirname(destination), { recursive: true });
    copyFileSync(source, destination);
    collected.push({ source: relative, path: destinationRelative, sha256: fileDigest(destination) });
  }
  return { collected, missing };
}

export async function runGates({ root, policy, plan, evidenceDir }) {
  validatePolicy(policy);
  const defaultParent = path.join(root, "runtime/verification");
  const runDir = evidenceDir
    ? path.resolve(root, evidenceDir)
    : path.join(
        defaultParent,
        `${new Date().toISOString().replaceAll(/[:.]/g, "-")}-${randomUUID().slice(0, 8)}`,
      );
  const allowedRoot = path.resolve(defaultParent);
  if (runDir !== allowedRoot && !runDir.startsWith(`${allowedRoot}${path.sep}`)) {
    throw new Error("evidence directory must stay under runtime/verification");
  }
  mkdirSync(path.dirname(runDir), { recursive: true });
  mkdirSync(runDir, { recursive: false });

  const before = worktreeFingerprint(root);
  const checks = [];
  for (const gate of plan.gates) {
    process.stdout.write(`\n[trust] ${gate.id}: ${gate.description}\n`);
    const result = await runCommand(root, runDir, gate);
    let status = result.spawnError || result.timedOut
      ? "inconclusive"
      : result.exitCode === 0
        ? "passed"
        : "failed";
    let error = result.spawnError?.message ?? null;
    if (result.timedOut) error = `timed out after ${gate.timeout_ms} ms`;

    if (gate.stdout_matches && status === "passed") {
      const expected = readFileSync(path.join(root, gate.stdout_matches));
      if (!result.stdout.equals(expected)) {
        status = "failed";
        error = `stdout does not match ${gate.stdout_matches}`;
      }
    }

    const artifacts = collectArtifacts(root, runDir, gate);
    if (artifacts.missing.length > 0 && status === "passed") {
      status = "failed";
      error = `missing declared artifacts: ${artifacts.missing.join(", ")}`;
    }
    checks.push({
      id: gate.id,
      description: gate.description,
      command: gate.command,
      started_at: new Date(result.started).toISOString(),
      finished_at: new Date().toISOString(),
      duration_ms: Date.now() - result.started,
      status,
      exit_code: result.exitCode,
      signal: result.signal,
      error,
      stdout: { path: result.stdoutName, sha256: fileDigest(path.join(runDir, result.stdoutName)) },
      stderr: { path: result.stderrName, sha256: fileDigest(path.join(runDir, result.stderrName)) },
      expected_stdout: gate.stdout_matches ?? null,
      artifacts: artifacts.collected,
      missing_artifacts: artifacts.missing,
    });
    process.stdout.write(`[trust] ${gate.id}: ${status}${error ? ` (${error})` : ""}\n`);
    if (status !== "passed") break;
  }

  const after = worktreeFingerprint(root);
  const worktreeChanged = before.head !== after.head || before.digest !== after.digest;
  let status = checks.some((check) => check.status === "failed")
    ? "failed"
    : checks.some((check) => check.status === "inconclusive")
      ? "inconclusive"
      : "passed";
  if (worktreeChanged) status = "failed";
  const manifest = {
    version: SCHEMA_VERSION,
    status,
    root: path.basename(root),
    paths: plan.paths,
    manual_requirements: plan.manual_requirements,
    independent_review: plan.independent_review
      ? { required: true, verdict: "pending" }
      : { required: false },
    before: {
      head: before.head,
      digest: before.digest,
      dirty: before.dirty,
      index_divergent: before.index_divergent,
    },
    after: {
      head: after.head,
      digest: after.digest,
      dirty: after.dirty,
      index_divergent: after.index_divergent,
    },
    worktree_changed: worktreeChanged,
    worktree_changes: worktreeChanged
      ? { before: before.entries, after: after.entries }
      : null,
    checks,
  };
  writeJsonAtomic(path.join(runDir, "manifest.json"), manifest);
  if (worktreeChanged) {
    process.stdout.write(`[trust] paths before: ${before.entries.map((entry) => entry.path).join(", ") || "none"}\n`);
    process.stdout.write(`[trust] paths after: ${after.entries.map((entry) => entry.path).join(", ") || "none"}\n`);
  }
  process.stdout.write(`\n[trust] ${status}\n[trust] manifest: ${path.join(runDir, "manifest.json")}\n`);
  for (const requirement of plan.manual_requirements) {
    process.stdout.write(`[trust] manual: ${requirement.id}: ${requirement.reason}\n`);
  }
  return { manifest, manifestPath: path.join(runDir, "manifest.json") };
}

function verifiedFile(runDir, entry, label, errors) {
  const relative = safeRelative(entry.path, label);
  const file = path.join(runDir, relative);
  if (!existsSync(file)) {
    errors.push(`${label} is missing: ${relative}`);
    return;
  }
  const actual = fileDigest(file);
  if (actual !== entry.sha256) errors.push(`${label} hash mismatch: ${relative}`);
}

export function verifyManifest(root, manifestPath) {
  const manifest = readJson(manifestPath);
  const errors = [];
  if (manifest.version !== SCHEMA_VERSION || !Array.isArray(manifest.checks)) {
    throw new Error("unsupported evidence manifest");
  }
  const runDir = path.dirname(manifestPath);
  for (const check of manifest.checks) {
    verifiedFile(runDir, check.stdout, `${check.id} stdout`, errors);
    verifiedFile(runDir, check.stderr, `${check.id} stderr`, errors);
    for (const artifact of check.artifacts ?? []) {
      verifiedFile(runDir, artifact, `${check.id} artifact`, errors);
    }
  }
  const fingerprint = worktreeFingerprint(root);
  const current = manifest.after.head === fingerprint.head && manifest.after.digest === fingerprint.digest;
  const valid = errors.length === 0 && !manifest.worktree_changed;
  const status = !valid
    ? "invalid"
    : !current
      ? "stale"
      : manifest.status;
  return { status, valid, current, errors, manifest };
}

function parseOptions(args) {
  const options = { paths: [] };
  for (let index = 0; index < args.length; index += 1) {
    const argument = args[index];
    if (argument === "--path") options.paths.push(args[++index]);
    else if (argument === "--profile") options.profile = args[++index];
    else if (argument === "--evidence-dir") options.evidenceDir = args[++index];
    else if (argument === "--auto") options.auto = true;
    else if (argument === "--dry-run") options.dryRun = true;
    else if (argument === "--json") options.json = true;
    else if (argument === "--allow-stale") options.allowStale = true;
    else if (argument === "--help" || argument === "-h") options.help = true;
    else if (!argument.startsWith("--") && !options.positional) options.positional = argument;
    else throw new Error(`unknown or incomplete option: ${argument}`);
  }
  return options;
}

function print(value, asJson) {
  process.stdout.write(asJson ? `${JSON.stringify(value, null, 2)}\n` : value);
}

function help() {
  return `VoiceLive agent trust\n\nCommands:\n  plan [--path <path> ...] [--json]\n  run (--auto | --profile <name>) [--dry-run] [--evidence-dir <dir>]\n  verify <manifest.json> [--allow-stale] [--json]\n  check-patch\n  status [--json]\n  list [--json]\n\nrun --auto reads tracked changes and untracked, non-ignored files.\nEvidence directories stay under runtime/verification.\n`;
}

async function main() {
  const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
  const [command = "help", ...rest] = process.argv.slice(2);
  const options = parseOptions(rest);
  if (options.help || command === "help") return print(help(), false);
  const policy = loadPolicy(root);

  if (command === "list") {
    if (options.json) return print(policy.profiles, true);
    for (const [name, gates] of Object.entries(policy.profiles)) {
      process.stdout.write(`${name}: ${gates.join(", ")}\n`);
    }
    return;
  }
  if (command === "check-patch") {
    const errors = checkPatch(root);
    for (const error of errors) process.stdout.write(`${error}\n`);
    if (errors.length) process.exitCode = 1;
    else process.stdout.write("patch checks passed\n");
    return;
  }
  if (command === "status") {
    const registry = loadRegistry(root);
    const missing = registry.workflows.flatMap((workflow) =>
      workflow.proof.filter((proof) => !existsSync(path.join(root, proof))).map((proof) => ({
        workflow: workflow.id,
        proof,
      })),
    );
    const result = { status: missing.length ? "invalid" : "ok", workflows: registry.workflows, missing };
    if (options.json) print(result, true);
    else {
      for (const workflow of registry.workflows) {
        process.stdout.write(`${workflow.id}: ${workflow.level} (${workflow.scope})\n`);
      }
      process.stdout.write(`registry: ${result.status}\n`);
    }
    if (missing.length) process.exitCode = 1;
    return;
  }
  if (command === "plan" || command === "run") {
    const automatic = command === "plan" || options.auto || !options.profile;
    const paths = options.paths.length ? options.paths : changedPaths(root);
    if (automatic && paths.length === 0) throw new Error("no changed paths; use --profile");
    const pathPlan = paths.length ? buildPlan(policy, paths) : null;
    const selectedProfile = options.profile;
    if (selectedProfile && !policy.profiles[selectedProfile]) {
      throw new Error(`unknown profile ${selectedProfile}`);
    }
    const plan = automatic ? pathPlan : {
      version: SCHEMA_VERSION,
      paths,
      gates: policy.profiles[selectedProfile].map((id) => ({ id, ...policy.gates[id] })),
      manual_requirements: pathPlan?.manual_requirements ?? [],
      independent_review: pathPlan?.independent_review ?? false,
    };
    if (command === "plan" || options.dryRun) {
      if (options.json) return print(plan, true);
      process.stdout.write(`paths:\n${plan.paths.map((item) => `  ${item}`).join("\n")}\n`);
      process.stdout.write(`gates:\n${plan.gates.map((gate) => `  ${gate.id}`).join("\n")}\n`);
      process.stdout.write(`manual requirements:\n${plan.manual_requirements.map((item) => `  ${item.id}: ${item.reason}`).join("\n") || "  none"}\n`);
      return;
    }
    const { manifest, manifestPath } = await runGates({
      root,
      policy,
      plan,
      evidenceDir: options.evidenceDir,
    });
    if (options.json) print({ manifestPath, ...manifest }, true);
    if (manifest.status !== "passed") process.exitCode = 1;
    return;
  }
  if (command === "verify") {
    if (!options.positional) throw new Error("verify requires a manifest path");
    const result = verifyManifest(root, path.resolve(root, options.positional));
    if (options.json) print(result, true);
    else {
      process.stdout.write(`${result.status}\n`);
      for (const error of result.errors) process.stdout.write(`${error}\n`);
    }
    if (!result.valid || result.manifest.status !== "passed" || (!result.current && !options.allowStale)) {
      process.exitCode = 1;
    }
    return;
  }
  throw new Error(`unknown command: ${command}`);
}

if (process.argv[1] && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href) {
  main().catch((error) => {
    process.stderr.write(`trust: ${error.message}\n`);
    process.exitCode = 2;
  });
}
