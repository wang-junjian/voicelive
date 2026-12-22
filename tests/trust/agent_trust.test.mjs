import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import {
  appendFileSync,
  chmodSync,
  mkdtempSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  buildPlan,
  changedPaths,
  checkPatch,
  loadPolicy,
  runGates,
  validatePolicy,
  validateRegistry,
  verifyManifest,
  worktreeFingerprint,
} from "../../scripts/agent-trust.mjs";

const ROOT = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "../..");

// Temporary repositories must not resolve the outer checkout's CI base commit.
delete process.env.VOICELIVE_TRUST_BASE;

function temporaryRepo(t) {
  const root = mkdtempSync(path.join(tmpdir(), "voicelive-trust-test-"));
  t.after(() => rmSync(root, { recursive: true, force: true }));
  execFileSync("git", ["init", "--quiet"], { cwd: root });
  execFileSync("git", ["config", "user.name", "Trust Test"], { cwd: root });
  execFileSync("git", ["config", "user.email", "trust@example.invalid"], { cwd: root });
  writeFileSync(path.join(root, "tracked.txt"), "initial\n");
  writeFileSync(path.join(root, ".gitignore"), "runtime/\n");
  execFileSync("git", ["add", "tracked.txt", ".gitignore"], { cwd: root });
  execFileSync("git", ["commit", "--quiet", "-m", "initial"], { cwd: root });
  return root;
}

function policyFor(gates) {
  return {
    version: 1,
    gates,
    profiles: { test: Object.keys(gates) },
    manual_requirements: {},
    rules: [],
    fallback: { profiles: ["test"] },
  };
}

function gate(command, extra = {}) {
  return {
    description: "test gate",
    command,
    timeout_ms: 10000,
    ...extra,
  };
}

function planFor(policy) {
  return {
    paths: ["tracked.txt"],
    gates: Object.entries(policy.gates).map(([id, value]) => ({ id, ...value })),
    manual_requirements: [],
    independent_review: false,
  };
}

test("dispatch keeps documentation cheap and fails closed on unknown paths", () => {
  const policy = loadPolicy(ROOT);
  const docs = buildPlan(policy, ["docs/agents/trust.md", "README.md"]);
  assert.deepEqual(docs.gates.map((gate) => gate.id), policy.profiles.trust);
  assert.equal(docs.independent_review, false);

  const unknown = buildPlan(policy, ["new-area/file.txt"]);
  assert.deepEqual(unknown.gates.map((gate) => gate.id), policy.profiles.full);
  assert.equal(unknown.independent_review, true);
  assert.ok(unknown.manual_requirements.some((item) => item.id === "unclassified-proof"));
});

test("Python bytecode caches are excluded without global ignore rules", () => {
  execFileSync("git", [
    "-c",
    "core.excludesFile=/dev/null",
    "check-ignore",
    "-q",
    "--",
    "tests/pipeline/__pycache__/harness.cpython-315.pyc",
  ], { cwd: ROOT });
});

test("the full profile cannot be silently downgraded", () => {
  const policy = loadPolicy(ROOT);
  assert.equal(buildPlan(policy, [".agents/trust-policy.json"]).independent_review, true);
  policy.profiles.full = ["trust-test", "diff-check"];
  assert.throws(() => validatePolicy(policy), /full profile must contain exactly/);
});

test("dispatch selects product and independent proof for protected paths", () => {
  const policy = loadPolicy(ROOT);
  const capture = buildPlan(policy, ["crates/core/src/run.rs"]);
  assert.ok(capture.gates.some((gate) => gate.id === "capture-run"));
  assert.ok(capture.manual_requirements.some((item) => item.id === "capture-run-negative-control"));
  assert.equal(capture.independent_review, true);

  const auth = buildPlan(policy, ["apps/core/src/auth.rs"]);
  assert.ok(auth.gates.some((gate) => gate.id === "security-boundary"));
  assert.equal(auth.independent_review, true);

  const native = buildPlan(policy, ["adapters/audio/macos/audio_host.swift"]);
  assert.ok(native.manual_requirements.some((item) => item.id === "native-audio-proof"));

  const entrypoint = buildPlan(policy, ["apps/core/src/main.rs"]);
  assert.ok(entrypoint.gates.some((gate) => gate.id === "security-boundary"));
  assert.equal(entrypoint.independent_review, true);

  const captureRuntime = buildPlan(policy, ["crates/core/src/session/capture_runtime.rs"]);
  assert.ok(captureRuntime.gates.some((gate) => gate.id === "capture-run"));
  assert.equal(captureRuntime.independent_review, true);

  const source = buildPlan(policy, ["crates/core/src/source.rs"]);
  assert.ok(source.manual_requirements.some((item) => item.id === "native-audio-proof"));
  assert.equal(source.independent_review, true);
});

test("routine trust requires explicit approval and stop conditions", () => {
  const registry = {
    version: 1,
    workflows: [{
      id: "nightly",
      level: "routine",
      scope: "isolated tests",
      proof: ["scripts/agent-trust.mjs"],
      routine: true,
    }],
  };
  assert.throws(() => validateRegistry(registry), /explicit approval/);
  registry.workflows[0].approval = { by: "user", on: "2026-12-21" };
  assert.throws(() => validateRegistry(registry), /stop conditions/);
  registry.workflows[0].stop_conditions = ["any failed gate"];
  assert.equal(validateRegistry(registry), registry);
});

test("passing evidence includes logs and declared artifacts", async (t) => {
  const root = temporaryRepo(t);
  writeFileSync(path.join(root, "proof.txt"), "visual proof\n");
  const policy = policyFor({
    pass: gate([process.execPath, "-e", "process.stdout.write('proof passed\\n')"], {
      artifacts: ["proof.txt"],
    }),
  });
  const { manifest, manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/pass",
  });
  assert.equal(manifest.status, "passed");
  assert.equal(manifest.checks[0].artifacts.length, 1);
  assert.equal(readFileSync(path.join(root, "runtime/verification/pass/pass.stdout.log"), "utf8"), "proof passed\n");
  assert.deepEqual(verifyManifest(root, manifestPath), {
    status: "passed",
    valid: true,
    current: true,
    errors: [],
    manifest,
  });
});

test("a failed gate cannot produce passing evidence", async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({ fail: gate([process.execPath, "-e", "process.exit(7)"]) });
  const { manifest, manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/fail",
  });
  assert.equal(manifest.status, "failed");
  assert.equal(manifest.checks[0].exit_code, 7);
  assert.equal(verifyManifest(root, manifestPath).status, "failed");
});

test("editing the patch makes prior evidence stale", async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({ pass: gate([process.execPath, "-e", "process.exit(0)"]) });
  const { manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/stale",
  });
  assert.equal(verifyManifest(root, manifestPath).status, "passed");
  appendFileSync(path.join(root, "tracked.txt"), "changed after proof\n");
  const result = verifyManifest(root, manifestPath);
  assert.equal(result.status, "stale");
  assert.equal(result.valid, true);
  assert.equal(result.current, false);
});

test("changing the worktree during a run invalidates the result", async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({
    mutate: gate([process.execPath, "-e", "require('node:fs').appendFileSync('tracked.txt', 'mutation\\n')"]),
  });
  const { manifest, manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/mutation",
  });
  assert.equal(manifest.status, "failed");
  assert.equal(manifest.worktree_changed, true);
  assert.deepEqual(manifest.worktree_changes.before, []);
  assert.deepEqual(manifest.worktree_changes.after.map((entry) => entry.path), ["tracked.txt"]);
  assert.equal(manifest.worktree_changes.after[0].sha256.length, 64);
  assert.equal(verifyManifest(root, manifestPath).status, "invalid");
});

test("tampering with a retained artifact is detected", async (t) => {
  const root = temporaryRepo(t);
  writeFileSync(path.join(root, "proof.txt"), "original\n");
  const policy = policyFor({
    pass: gate([process.execPath, "-e", "process.exit(0)"], { artifacts: ["proof.txt"] }),
  });
  const { manifest, manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/tamper",
  });
  appendFileSync(path.join(root, "runtime/verification/tamper", manifest.checks[0].artifacts[0].path), "tampered\n");
  const result = verifyManifest(root, manifestPath);
  assert.equal(result.status, "invalid");
  assert.equal(result.valid, false);
  assert.match(result.errors[0], /hash mismatch/);
});

test("generated contract output must match the committed file", async (t) => {
  const root = temporaryRepo(t);
  writeFileSync(path.join(root, "expected.txt"), "expected\n");
  const policy = policyFor({
    generated: gate([process.execPath, "-e", "process.stdout.write('different\\n')"], {
      stdout_matches: "expected.txt",
    }),
  });
  const { manifest } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/contract",
  });
  assert.equal(manifest.status, "failed");
  assert.match(manifest.checks[0].error, /does not match/);
});

test("untracked executable-bit changes invalidate the fingerprint", (t) => {
  const root = temporaryRepo(t);
  writeFileSync(path.join(root, "tool.sh"), "#!/bin/sh\nexit 0\n", { mode: 0o755 });
  const before = worktreeFingerprint(root);
  chmodSync(path.join(root, "tool.sh"), 0o644);
  const after = worktreeFingerprint(root);
  assert.notEqual(before.digest, after.digest);
  assert.equal(before.entries[0].mode, "755");
  assert.equal(after.entries[0].mode, "644");
});

test("staging identical content preserves current evidence", async (t) => {
  const root = temporaryRepo(t);
  appendFileSync(path.join(root, "tracked.txt"), "ready to stage\n");
  writeFileSync(path.join(root, "new.txt"), "new file\n");
  const policy = policyFor({ pass: gate([process.execPath, "-e", "process.exit(0)"]) });
  const { manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/staging",
  });
  execFileSync("git", ["add", "tracked.txt", "new.txt"], { cwd: root });
  const result = verifyManifest(root, manifestPath);
  assert.equal(result.status, "passed");
  assert.equal(result.current, true);
});

test("partial staging preserves evidence for identical worktree content", async (t) => {
  const root = temporaryRepo(t);
  appendFileSync(path.join(root, "tracked.txt"), "stage only this file\n");
  writeFileSync(path.join(root, "new.txt"), "leave this file unstaged\n");
  const policy = policyFor({ pass: gate([process.execPath, "-e", "process.exit(0)"]) });
  const { manifestPath } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/partial-staging",
  });
  execFileSync("git", ["add", "tracked.txt"], { cwd: root });
  const result = verifyManifest(root, manifestPath);
  assert.equal(result.status, "passed");
  assert.equal(result.current, true);
});

test("index-only tracked changes cannot reuse clean evidence", async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({ pass: gate([process.execPath, "-e", "process.exit(0)"]) });
  const clean = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/index-only-clean",
  });
  appendFileSync(path.join(root, "tracked.txt"), "staged only\n");
  execFileSync("git", ["add", "tracked.txt"], { cwd: root });
  execFileSync("git", ["restore", "--source=HEAD", "--worktree", "--", "tracked.txt"], { cwd: root });
  assert.deepEqual(changedPaths(root), ["tracked.txt"]);
  assert.equal(worktreeFingerprint(root).index_divergent, true);
  assert.equal(verifyManifest(root, clean.manifestPath).status, "stale");

  const divergent = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/index-only-divergent",
  });
  const replacement = execFileSync("git", ["hash-object", "-w", "--stdin"], {
    cwd: root,
    input: "different staged content\n",
    encoding: "utf8",
  }).trim();
  execFileSync("git", ["update-index", "--cacheinfo", `100644,${replacement},tracked.txt`], { cwd: root });
  assert.equal(verifyManifest(root, divergent.manifestPath).status, "stale");
});

test("an added-then-deleted worktree file cannot reuse clean evidence", async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({ pass: gate([process.execPath, "-e", "process.exit(0)"]) });
  const clean = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/index-added-clean",
  });
  writeFileSync(path.join(root, "new.txt"), "staged addition \n");
  execFileSync("git", ["add", "new.txt"], { cwd: root });
  rmSync(path.join(root, "new.txt"));
  assert.deepEqual(changedPaths(root), ["new.txt"]);
  const fingerprint = worktreeFingerprint(root);
  assert.equal(fingerprint.index_divergent, true);
  assert.equal(fingerprint.entries[0].present, false);
  assert.ok(checkPatch(root).some((error) => error.includes("trailing whitespace")));
  assert.equal(verifyManifest(root, clean.manifestPath).status, "stale");
});

test("patch checks cover untracked files and committed base-to-head changes", (t) => {
  const root = temporaryRepo(t);
  assert.throws(() => checkPatch(root, "not-a-sha"), /must be a full commit SHA/);
  const base = execFileSync("git", ["rev-parse", "HEAD"], { cwd: root, encoding: "utf8" }).trim();
  writeFileSync(path.join(root, "untracked.txt"), "plain text\ntrailing space \n");
  assert.ok(checkPatch(root).some((error) => error.includes("untracked.txt:2: trailing whitespace")));
  rmSync(path.join(root, "untracked.txt"));

  appendFileSync(path.join(root, "tracked.txt"), "committed trailing space \n");
  execFileSync("git", ["add", "tracked.txt"], { cwd: root });
  execFileSync("git", ["commit", "--quiet", "-m", "whitespace regression"], { cwd: root });
  assert.ok(checkPatch(root, base).some((error) => error.includes("trailing whitespace")));
});

test("spawn failure is inconclusive rather than passed", async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({ missing: gate(["/definitely/missing/trust-command"]) });
  const { manifest } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/spawn-error",
  });
  assert.equal(manifest.status, "inconclusive");
  assert.equal(manifest.checks[0].status, "inconclusive");
});

test("timeout kills the whole process group and seals evidence", { timeout: 6000 }, async (t) => {
  const root = temporaryRepo(t);
  const policy = policyFor({
    descendants: gate([
      process.execPath,
      "-e",
      "require('node:child_process').spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], {stdio: 'inherit'}); setInterval(() => {}, 1000)",
    ], { timeout_ms: 200 }),
  });
  const started = Date.now();
  const { manifest } = await runGates({
    root,
    policy,
    plan: planFor(policy),
    evidenceDir: "runtime/verification/timeout-tree",
  });
  assert.ok(Date.now() - started < 5000, "descendant kept evidence pipes open");
  assert.equal(manifest.status, "inconclusive");
  assert.equal(manifest.checks[0].status, "inconclusive");
  assert.match(manifest.checks[0].error, /timed out/);
});
