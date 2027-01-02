"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { context } = require("../dx/collector");
const { read, render } = require("../dx");
const { record } = require("../dx/benchmark");
const { dependencies, patch, run, sample, verifyBuild, workloads } = require("../dx/benchmark/build");
const { shouldMeasure } = require("../dx/benchmark/plan");

function cargo(artifacts) {
  const messages = artifacts.map(([name, fresh]) => ({ reason: "compiler-artifact", target: { name }, fresh }));
  messages.push({ reason: "build-finished", success: true });
  return messages.map((item) => JSON.stringify(item)).join("\n");
}

test("an edit needs a unique unchanged anchor, a fresh control and a rebuild of the edited target", () => {
  const edit = { text: "limit reached" };
  const source = 'detail: "limit reached",';
  const edited = patch(source, edit);
  assert.equal(edited, 'detail: "limit reached.",');
  assert.throws(() => patch(edited, edit), /stale-edit/);
  assert.throws(() => patch(source + source, edit), /stale-edit/);

  const fresh = cargo([["lib", true]]);
  const changed = cargo([["lib", false], ["app", false]]);
  assert.equal(verifyBuild(fresh, "fresh"), 0);
  assert.throws(() => verifyBuild(changed, "fresh"), /unprimed/);
  assert.throws(() => verifyBuild(fresh, "measure", "lib"), /no-recompilation/);
  assert.throws(() => verifyBuild(cargo([["app", false]]), "measure", "lib"), /no-recompilation/);
  assert.equal(verifyBuild(changed, "measure", "lib"), 2);
});

test("package counting excludes the root, collapses repeated edges and keeps distinct versions and sources", () => {
  const tree = [
    "collective-cli v1.0.0 (/src)", "shared v1.0.0", "shared v1.0.0 (*)", "shared v2.0.0",
    "other v1.0.0 (/a)", "other v1.0.0 (/b)", "other v1.0.0 (/a) (*)",
  ];
  assert.equal(dependencies(tree.join("\n")), 4);
});

test("optional shipping builds, default builds and primed edits cannot share an observation identity", () => {
  const metadata = context();
  const records = workloads({ features: { default: [], example: [] } }).map((spec) =>
    record(metadata, spec, [sample(spec.metric, spec.scope, 500, "ms")]));
  assert.equal(new Set(records.map((item) => item.invocation)).size, records.length);
  const feature = records.find((item) => item.recipe.features === "example");
  assert.equal(feature.recipe.members, "collective-cli");
  assert.equal(feature.environment.target_origin, "empty");
  const edit = records.find((item) => item.samples[0].metric === "build.edit");
  assert.equal(edit.environment.target_origin, "existing");
  assert.ok(edit.environment.warmed_by);
  assert.match(render(edit), /build.edit.*500 ms/);
});

test("prerelease and unreadable toolchains still publish a wrong-toolchain batch", (t) => {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "collective-benchmark-test-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  fs.cpSync(path.resolve(__dirname, "../dx"), path.join(root, "tools/dx"), { recursive: true });
  function stub(name, script) {
    fs.writeFileSync(path.join(root, name), `#!/bin/sh\n${script}\n`, { mode: 0o755 });
  }
  stub("git", `echo ${"a".repeat(40)}`);
  stub("tar", `: > Cargo.lock\necho 'channel = "1.2.3"' > rust-toolchain.toml`);
  stub("rustc", 'echo "$TEST_RUSTC"');
  stub("cargo", 'echo "$TEST_CARGO"');

  const host = "x86_64-unknown-linux-gnu";
  for (const [rust, cargo, expected] of [
    [`release: 1.2.3-nightly\nhost: ${host}`, "cargo 1.2.3", [null, "1.2.3", host]],
    ["release: 1.2.3\nhost: invalid/host", "cargo 1.2.3-beta.1", ["1.2.3", null, null]],
    ["unrecognized", "unrecognized", [null, null, null]],
  ]) {
    const result = spawnSync(process.execPath, ["tools/dx/benchmark"], {
      cwd: root, encoding: "utf8",
      env: { ...process.env, PATH: `${root}${path.delimiter}${process.env.PATH}`, GITHUB_ACTIONS: "false",
        TEST_RUSTC: rust, TEST_CARGO: cargo },
    });
    assert.equal(result.status, 1, result.stderr);
    assert.match(result.stdout, /build\.fetch partial \(wrong-toolchain\)/, result.stderr);
    const out = /^Results: (.+)$/m.exec(result.stdout)[1];
    const batch = read(path.join(root, out, "records/build.batch.json"));
    assert.equal(batch.outcome.failure_class, "setup");
    const { environment } = batch;
    assert.deepEqual([environment.rustc, environment.cargo, environment.target], expected);
  }
});

test("a spent budget stops before starting the next command", () => {
  assert.throws(() => run("not-a-command", [], { deadline: 0 }), { kind: "timeout", exit: 124 });
});

test("nightly runs skip only an already measured main; a dispatch always measures its requested revision", () => {
  const revision = "1".repeat(40);
  const earlier = "2".repeat(40);
  const previous = { head_branch: "main", event: "schedule", head_sha: revision, conclusion: "success" };
  assert.equal(shouldMeasure("schedule", revision, []), true);
  assert.equal(shouldMeasure("schedule", revision, [previous]), false);
  assert.equal(shouldMeasure("schedule", revision, [{ ...previous, conclusion: "failure" }]), true);
  assert.equal(shouldMeasure("schedule", revision, [{ ...previous, head_sha: earlier }, previous]), true);
  const manual = { ...previous, event: "workflow_dispatch", display_title: `Build benchmark ${earlier}` };
  assert.equal(shouldMeasure("schedule", revision, [manual]), true);
  assert.equal(shouldMeasure("workflow_dispatch", revision, [previous]), true);
  assert.throws(() => shouldMeasure("workflow_dispatch", "--untrusted", []), /commit SHA/);
});
