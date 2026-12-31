"use strict";

const assert = require("node:assert/strict");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { after, it } = require("node:test");
const { read, render } = require("../dx");
const { spawnUntil } = require("../dx/budget");
const { context } = require("../dx/collector");
const { actionsContext, changes, collect, instrument } = require("../dx/coverage");
const { plan } = require("../dx/coverage/plan");
const { completeCoverage } = require("../dx/coverage/report");
const { productionScope } = require("../dx/coverage/scope");
const { publish, replay: replaySummary } = require("../dx/history");

const root = fs.mkdtempSync(path.join(os.tmpdir(), "collective-coverage-test-"));
after(() => fs.rmSync(root, { recursive: true, force: true }));
const cli = "crates/collective-cli/src/main.rs";
const sim = "crates/collective-sim-cli/src/main.rs";
const simBench = "crates/collective-sim-cli/src/benchmark.rs";
const lib = "crates/collective-fs/src/lib.rs";
const build = "crates/collective-fs/src/build.rs";
const absolute = (file) => path.join(root, file);
function source(file, text) {
  fs.mkdirSync(path.dirname(absolute(file)), { recursive: true });
  fs.writeFileSync(absolute(file), text);
}

source(cli, `fn main() {
    match parse_command(env::args_os().skip(1)) {
        _ => print(),
    }
}
// #[cfg(test)]
#[cfg(test)]
mod checks {
    fn first() { let _ = r##"}"##; }
    /* } /* } */ } */
    fn second() {}
}
#[cfg(test)]
#[inline]
fn helper() {}
fn untested() {}
#[cfg(test)] mod candidate;
#[cfg(any(test, target_os = "macos"))] mod os;
#[cfg(feature = "extra")] mod optional;
mod fixtures;
mod generated;
`);
source(sim, `mod benchmark;
fn main() {
    match parse_cli_args(env::args().skip(1)) { _ => () }
}`);
source(simBench, `pub fn run() {}
#[bench]
fn micro() {}
`);
source(lib, `#[cfg(not(test))]
pub fn read() {
    ok();
}
mod build;`);
source(build, "fn assemble() {}");

function pkg(name, kind, file, runtime = "io") {
  return {
    name, id: name, metadata: { collective: { runtime } },
    features: name === "collective-cli" ? { default: [], extra: [] } : {},
    targets: [{ kind: [kind], src_path: absolute(file) }],
  };
}
const packages = [
  pkg("collective-cli", "bin", cli),
  pkg("collective-sim-cli", "bin", sim),
  pkg("collective-fs", "lib", lib),
  pkg("collective-parity", "bin", "crates/collective-parity/src/main.rs"),
  pkg("collective-mount", "lib", "crates/collective-mount/src/lib.rs", "isolated"),
];
const scope = productionScope({
  packages, workspace_root: root, workspace_members: packages.map((p) => p.id),
  resolve: { nodes: packages.map(({ id }) => ({ id, features: [] })) },
}, ['target_os="linux"']);

const excluded = [
  "crates/collective-parity/src/main.rs", "crates/collective-mount/src/lib.rs",
  "crates/collective-fs/tests/read.rs", "crates/collective-fs/examples/read.rs",
  "crates/collective-fs/benches/read.rs", "crates/collective-fs/build.rs",
  "target/debug/build/generated.rs", `/dependency/${lib}`,
  ...["candidate", "os", "optional", "fixtures", "generated"].map(
    (name) => `crates/collective-cli/src/${name}.rs`),
];

function file(filename, counters) {
  return {
    filename,
    segments: counters.flatMap(([line, hits, col = 1]) => [
      [line, col, hits, true, true, false], [line, col + 1, 0, false, false, false],
    ]),
  };
}
const region = (line, hits, col = 1) => [line, col, line, col + 1, hits, 0, 0, 0];
const parent = {
  files: [
    file(cli, [[2, 0], [3, 1], [3, 0, 5], [9, 1], [11, 1], [15, 1], [16, 0]]),
    file(sim, [[3, 1]]),
    file(simBench, [[1, 1], [3, 1]]),
    { filename: lib, segments: [
      [2, 1, 4, true, true, false], [4, 2, 0, false, false, false],
      [5, 1, 4, true, false, true], [5, 3, 0, false, false, false],
    ] },
    file(build, [[1, 1]]),
    ...excluded.map((name) => file(name, [[1, 1]])),
  ],
  functions: [
    { filenames: [cli, lib], regions: [
      region(2, 0), region(3, 1), region(3, 0, 5), region(9, 1), region(11, 1), region(15, 1), region(16, 0),
      [2, 1, 4, 2, 4, 1, 0, 0], [5, 1, 5, 3, 4, 1, 0, 3],
    ] },
    { filenames: [sim], regions: [region(3, 1)] },
    { filenames: [simBench], regions: [region(1, 1), region(3, 1)] },
    { filenames: [build], regions: [region(1, 1)] },
    ...excluded.map((name) => ({ filenames: [name], regions: [region(1, 1)] })),
  ],
};
const child = {
  files: [file(absolute(cli), [[2, 1], [3, 0]])],
  functions: [{ filenames: [absolute(cli)], regions: [region(2, 1), region(3, 0)] }],
};
const exported = {
  type: "llvm.coverage.json.export", version: "3.1.0", data: [parent, child],
  cargo_llvm_cov: { version: "0.8.5", manifest_path: absolute("Cargo.toml") },
};
const metadata = { ...context(), revision: "a".repeat(40) };
const diff = {
  base: "b".repeat(40),
  patch: `diff --git a/${cli} b/${cli}
--- a/${cli}
+++ b/${cli}
@@ -2 +2 @@ fn main()
-    old()
+    match parse_command(env::args_os().skip(1)) {
@@ -8,0 +9,3 @@
+    fn first() { let _ = r##"}"##; }
+    /* } /* } */ } */
+    fn second() {}
@@ -15,0 +16 @@
+fn untested() {}
diff --git a/${lib} b/${lib}
--- a/${lib}
+++ b/${lib}
@@ -4,2 +3,0 @@
-deleted
-deleted
diff --git a/old.rs b/${build}
similarity index 100%
rename from old.rs
rename to ${build}
`,
};
const replay = (run = {}, changes = diff) => collect(metadata, scope, changes, {
  exported, childProblem: null, deliberateCrashes: 0, status: 0, signal: null, ...run,
}, 321.4);
function sample(record, name, scope = "workspace") {
  const item = record.samples.find((s) => s.metric === `coverage.${name}` && s.scope === scope);
  assert.ok(item, `missing ${name} for ${scope}`);
  return item;
}

it("merges child-only hits, excludes test-only Rust, and sums distinct locations before division", () => {
  assert.ok(scope.files.has(simBench));
  assert.ok(!scope.files.has("crates/collective-fs/benches/read.rs"));
  const { record, details } = replay();
  const file = absolute("record.json");
  fs.writeFileSync(file, JSON.stringify(record));
  assert.deepEqual(read(file, { revision: metadata.revision, base: diff.base }), record);
  for (const [name, lines, regions] of [
    ["collective-cli", [2, 3], [2, 4]],
    ["collective-fs", [4, 4], [2, 2]],
    ["collective-sim-cli", [2, 2], [2, 2]],
    ["workspace", [8, 9], [6, 8]],
  ]) {
    for (const [metric, pair] of [["lines", lines], ["regions", regions]]) {
      const item = sample(record, metric, name);
      assert.deepEqual([item.value, item.total], pair);
    }
  }
  assert.match(render(record), /coverage\.regions 6\/8 count \(75\.00%/);
  assert.match(details.join("\n"), /collective-cli:extra.*target_os="macos"/);
  assert.ok(details.includes(`Child-only hit: ${cli}:2`));
  assert.ok(details.includes(`Excluded mapped #[cfg(test)] line: ${cli}:9`));
  assert.ok(details.includes("Excluded packages: collective-parity, collective-mount"));
  assert.deepEqual(record.samples.filter((s) => s.unit === "ms").map((s) => [s.metric, s.value]), [["coverage.cost", 321]]);
  assert.equal(record.recipe.instrumentation, "cargo-llvm-cov-0.8.5");
  assert.ok(!JSON.stringify(record).includes(root));
});

it("intersects only new-side production lines and keeps annotations out of the bounded record", () => {
  const { record, details } = replay();
  assert.match(render(record), /coverage\.changed_lines 1\/2 count \(50\.00%, 1 missed\)/);
  assert.deepEqual(details.filter((s) => s.includes("missed")), [`${cli}:16: missed changed line`]);
  assert.equal(sample(record, "changed_lines", "collective-fs").reason, "not-applicable");
  assert.match(render(replay({}, { ...diff, patch: "" }).record), /coverage\.changed_lines not applicable/);
  const missing = replay({}, { base: null, patch: null }).record;
  assert.match(render(missing), /coverage\.changed_lines unavailable \(missing-merge-base\)/);
  assert.equal(sample(missing, "lines").status, "ok");
  const unaffected = replay({ childProblem: "killed-child" }, {
    ...diff, patch: `+++ b/${lib}\n@@ -3 +3 @@\n-old\n+new\n`,
  }).record;
  assert.equal(sample(unaffected, "changed_lines", "collective-cli").reason, "not-applicable");
  assert.equal(sample(unaffected, "changed_lines").value, 1);
});

it("does not treat missing maps or child-only counters as zero hits or an empty diff", () => {
  const incomplete = structuredClone(exported);
  incomplete.data[0].files = incomplete.data[0].files.filter((f) => f.filename !== build);
  for (const [data, crate, reason] of [
    [incomplete, "collective-fs", "missing-map"],
    [{ ...exported, data: [parent] }, "collective-cli", "missing-child-counter"],
    [null, "collective-cli", "missing-map"],
  ]) {
    const { record } = replay({ exported: data });
    for (const name of [crate, "workspace"]) {
      assert.equal(sample(record, "lines", name).status, "partial");
      assert.equal(sample(record, "regions", name).reason, reason);
      assert.equal(sample(record, "changed_lines", name).status, "missing");
      assert.ok(!Object.hasOwn(sample(record, "lines", name), "value"));
    }
  }
});

it("uses a fresh debug CLI and detects missing profiles, killed children and nested builds", () => {
  const runs = new Set();
  const cases = [
    [null, null],
    ["cli", "missing-child-profile"],
    ["walkthrough", "missing-child-profile"],
    ["filesystem", "missing-child-profile"],
    ["killed-child", "killed-child"],
    ["nested-build", "unverified-nested-build"],
  ];
  for (const [fault, reason] of cases) {
    const run = instrument(scope.isolated, (command, args, { env }) => {
      assert.equal(command, "cargo");
      assert.deepEqual(args.slice(0, -2), [
        "llvm-cov", "--locked", "--offline", "--workspace", "--json", "--no-clean", "--exclude", "collective-mount",
      ]);
      const target = env.CARGO_LLVM_COV_TARGET_DIR;
      assert.ok(path.isAbsolute(target));
      assert.deepEqual(fs.readdirSync(target), []);
      assert.deepEqual(fs.readdirSync(env.CARGO_LLVM_COV_BUILD_DIR), []);
      assert.equal(fs.statSync(target).mode & 0o077, 0);
      runs.add(target);
      assert.equal(env.LLVM_PROFILE_FILE_NAME, "%m-%p.profraw");
      assert.equal(env.LLVM_PROFILE_FILE, path.join(target, "%m-%p.profraw"));
      assert.equal(env.COLLECTIVE_BIN, path.join(target, "debug", "collective"));
      fs.mkdirSync(path.join(target, "debug"));
      fs.writeFileSync(env.COLLECTIVE_BIN, "");
      for (const [pid, harness] of ["cli", "cli", "walkthrough", "filesystem"].entries()) {
        fs.writeFileSync(path.join(env.COLLECTIVE_DX_CHILDREN, `${harness}-${pid}`), "");
        if (pid !== 0 && harness === fault) continue;
        fs.writeFileSync(path.join(target, `123_0-${pid}.profraw`), "profile");
      }
      if (fault === "killed-child" || fault === "nested-build") {
        fs.writeFileSync(path.join(env.COLLECTIVE_DX_CHILDREN, fault), "");
      }
      fs.writeFileSync(args.at(-1), JSON.stringify(exported));
      return { status: 0, signal: null };
    });
    const { record, details } = replay(run);
    assert.equal(sample(record, "lines").status, reason ? "partial" : "ok");
    if (reason) {
      assert.equal(sample(record, "regions", "collective-cli").reason, reason);
      assert.match(details.join("\n"), /Partial workspace lines: observed 8\/9 .*diagnostic only/);
    }
    assert.equal(sample(record, "lines", "collective-fs").status, "ok");
  }
  assert.equal(runs.size, cases.length);
  for (const dir of runs) assert.ok(!fs.existsSync(dir));
});

const survivors = ["cli-1", "walkthrough-2", "filesystem-3"];
function withCrashes(markers, profiles = [1, 2, 3], data = exported) {
  return instrument(scope.isolated, (_, args, { env }) => {
    const target = env.CARGO_LLVM_COV_TARGET_DIR;
    fs.mkdirSync(path.join(target, "debug"));
    fs.writeFileSync(env.COLLECTIVE_BIN, "");
    for (const name of [
      ...markers, "walkthrough-4", "crash-walkthrough-4", "crash-collective-5", "crash-collective-6",
    ]) fs.writeFileSync(path.join(env.COLLECTIVE_DX_CHILDREN, name), "");
    for (const pid of profiles) fs.writeFileSync(path.join(target, `123_0-${pid}.profraw`), "profile");
    fs.writeFileSync(args.at(-1), JSON.stringify(data));
    return { status: 0, signal: null };
  });
}

it("reports confirmed deaths only in text evidence without changing hits, totals or diff semantics", () => {
  const run = withCrashes(survivors);
  for (const changes of [diff, { ...diff, patch: "" }, { base: null, patch: null }]) {
    const { record, report, evidence } = replay(run, changes);
    const ordinary = replay({}, changes);
    assert.deepEqual(record, ordinary.record);
    assert.equal(report, ordinary.report);
    assert.doesNotMatch(report, /SIGKILL|unflushed/i);
    assert.match(evidence, /Confirmed crash-recovery SIGKILLs: 3\. Unflushed counters .* omitted/);
  }
  const { record } = replay(run);
  for (const name of ["collective-cli", "workspace"]) {
    const changed = sample(record, "changed_lines", name);
    assert.deepEqual([changed.status, changed.value, changed.total], ["ok", 1, 2]);
  }
});

it("never lets a confirmed crash satisfy a required child check or mask another loss", () => {
  const missingMap = { ...parent, files: parent.files.filter((f) => f.filename !== cli) };
  for (const [reason, markers, profiles, data] of [
    ["killed-child", [...survivors, "killed-child"]],
    ["unverified-nested-build", ["cli-7", "killed-child", "nested-build"]],
    ["missing-child-profile", ["cli-7", "killed-child"]],
    ["missing-child-profile", [...survivors, "walkthrough-7"]],
    ["missing-child-profile", [...survivors, "cli-5"]],
    ["missing-child-harness", ["cli-1", "filesystem-3", "killed-child"], [1, 3]],
    ["missing-child-counter", survivors, [1, 2, 3], { ...exported, data: [parent] }],
    ["missing-map", survivors, [1, 2, 3], { ...exported, data: [missingMap] }],
    ["ambiguous-child-profile", survivors, [1, 2, 3, 4]],
    ["ambiguous-child-profile", [...survivors, "crash-walkthrough-7"]],
    ["ambiguous-child-profile", [...survivors, "crash-collective-4"]],
  ]) {
    const { record, evidence } = replay(withCrashes(markers, profiles, data));
    for (const name of ["collective-cli", "workspace"]) {
      for (const metric of ["lines", "regions", "changed_lines"]) {
        const status = metric === "changed_lines" ? "missing" : "partial";
        assert.deepEqual(sample(record, metric, name), { metric: `coverage.${metric}`, scope: name, status, reason });
      }
    }
    assert.equal(sample(record, "lines", "collective-fs").status, "ok");
    if (reason === "killed-child") assert.match(evidence, /Confirmed crash-recovery SIGKILLs: 3\./);
  }
});

it("discards an unfinished export on termination but retains the coverage cost for diagnosis", () => {
  const run = instrument([], (_, args) => {
    fs.writeFileSync(args.at(-1), JSON.stringify(exported));
    return { status: null, signal: "SIGKILL" };
  });
  const { record } = replay(run);
  assert.equal(record.outcome.signal, "SIGKILL");
  assert.ok(record.outcome.diagnostic_only);
  assert.equal(sample(record, "lines").status, "partial");
  assert.equal(sample(record, "changed_lines").status, "missing");
  assert.equal(sample(record, "cost").value, 321);
});

it("records timeout gaps and elapsed cost even if preparation consumed the budget", () => {
  const expired = spawnUntil(0, "not-a-command", [], {});
  const stopped = instrument([], (...args) => spawnUntil(0, ...args));
  for (const [input, run] of [[undefined, expired], [scope, stopped]]) {
    const { record, evidence } = collect(metadata, input, diff, run, 1020001);
    assert.equal(record.outcome.failure_class, "timeout");
    assert.equal(record.outcome.exit_code, 124);
    assert.equal(record.outcome.diagnostic_only, true);
    assert.equal(sample(record, "cost").value, 1020001);
    assert.equal(sample(record, "lines").status, "partial");
    assert.equal(sample(record, "changed_lines").status, "missing");
    assert.equal(sample(record, "regions", input ? "collective-cli" : "workspace").reason, "budget-exhausted");
    assert.match(evidence, /time budget exhausted/);
    assert.equal(completeCoverage(record), false);
  }
});

function job(revision, run = 100) {
  const dir = fs.mkdtempSync(path.join(root, "job-"));
  return {
    RUNNER_TEMP: dir, GITHUB_OUTPUT: path.join(dir, "output"), GITHUB_STEP_SUMMARY: path.join(dir, "summary"),
    GITHUB_REPOSITORY: metadata.repo, GITHUB_RUN_ID: String(run), GITHUB_RUN_ATTEMPT: "1",
    GITHUB_EVENT_NAME: "schedule", GITHUB_REF: "refs/heads/main", GITHUB_SHA: revision,
    DX_REVISION: revision, DX_IMAGE: `rust@sha256:${"d".repeat(64)}`, DX_JOB: String(run + 1000),
    DX_DIAGNOSTICS: "12345",
  };
}

function actionsRecord(env, problem = null, base = diff) {
  const input = structuredClone(metadata);
  input.revision = env.DX_REVISION;
  Object.assign(input.environment, { rustc: "1.100.0", cargo: "1.100.0", target: "x86_64-unknown-linux-gnu" });
  actionsContext(input, env);
  return collect(input, scope, base, {
    exported, status: 0, signal: null, deliberateCrashes: 3, childProblem: problem,
  }, 123456).record;
}

async function prepare(env, runs) {
  const repository = { full_name: env.GITHUB_REPOSITORY };
  const jobs = (id, sha, attempt) => ({
    name: "coverage", head_sha: sha, id: id + 1000, run_id: id, run_attempt: attempt,
    started_at: "2026-01-01T00:00:00Z", conclusion: "success",
  });
  const workflow = runs.map(({ id, record, sha, event, conclusion }) => ({
    id, head_sha: sha ?? record.revision, head_branch: "main", path: ".github/workflows/coverage.yml",
    repository, head_repository: repository, event: event ?? "schedule", conclusion: conclusion ?? "success",
    run_attempt: record?.attempt ?? 1, display_title: `Coverage trial ${record?.revision}`,
  }));
  async function get(endpoint) {
    if (endpoint === `jobs/${env.DX_JOB}`) return jobs(Number(env.GITHUB_RUN_ID), env.GITHUB_SHA, 1);
    if (endpoint.startsWith("workflows/coverage.yml/")) return { workflow_runs: workflow, total_count: runs.length };
    if (endpoint === "artifacts?per_page=100") {
      const artifacts = workflow.filter((run, i) => runs[i].record).map((run) => ({
        id: run.id, workflow_run: run, name: `dx-coverage-${run.id}-${run.run_attempt}`, size_in_bytes: 2000,
      }));
      return { artifacts, total_count: artifacts.length };
    }
    const id = Number(endpoint.split("/")[1]);
    const run = workflow.find((r) => r.id === id);
    if (endpoint === `runs/${id}/jobs`) return { jobs: [jobs(id, run.head_sha, run.run_attempt)] };
    if (endpoint === `artifacts/${id}/zip`) return runs.find((r) => r.id === id).record;
    throw new Error(`unexpected request ${endpoint}`);
  }
  await plan(env, get, (record) => new Map([["coverage.json", record]]));
  return fs.readFileSync(env.GITHUB_OUTPUT, "utf8");
}

it("skips only an exact measured main revision, not later skipped, failed, partial or unrelated runs", async () => {
  const last = metadata.revision;
  const current = "c".repeat(40);
  const previous = actionsRecord(job(last, 1), null, changes(null, last));
  assert.equal(sample(previous, "changed_lines").reason, "missing-merge-base");
  const runs = [
    { id: 1, record: previous },
    { id: 2, record: actionsRecord(job(current, 2), "missing-child-profile") },
    { id: 3, sha: current },
    { id: 4, sha: current, conclusion: "failure" },
    { id: 5, sha: current, event: "workflow_dispatch", record: actionsRecord(job("e".repeat(40), 5)) },
  ];
  assert.match(await prepare(job(current), runs), new RegExp(`measure=true\\nrevision=${current}\\nbase=${last}\\n`));
  const same = job(last);
  assert.match(await prepare(same, runs), /measure=false/);
  assert.match(fs.readFileSync(same.GITHUB_STEP_SUMMARY, "utf8"), /Skipped: main is still at measured/);
  assert.match(await prepare(job(current), []), /measure=true\nrevision=.*\nbase=\n/);
  const retry = actionsRecord({ ...job(current, 6), GITHUB_RUN_ATTEMPT: "2" });
  assert.match(await prepare(job(current), [...runs, { id: 6, record: retry }]), /measure=false/);
});

it("always dispatches the requested checkout and explicit base and replays the same Actions table offline", async () => {
  const env = { ...job("c".repeat(40)), GITHUB_EVENT_NAME: "workflow_dispatch",
    DX_REVISION: metadata.revision, DX_BASE: diff.base };
  const previous = actionsRecord(job(metadata.revision, 1));
  const output = await prepare(env, [{ id: 1, record: previous }]);
  assert.match(output, new RegExp(`measure=true\\nrevision=${metadata.revision}\\nbase=${diff.base}\\n`));
  const record = actionsRecord(env);
  assert.equal(record.environment.image, "d".repeat(64));
  assert.equal(record.environment.runner, "ubuntu-24.04");
  assert.equal(completeCoverage(record), true);
  const dir = path.join(env.RUNNER_TEMP, "dx-coverage/records");
  fs.mkdirSync(dir);
  fs.writeFileSync(path.join(dir, "coverage.json"), JSON.stringify(record));
  await publish("coverage", env, () => { throw new Error("unexpected second history fetch"); });
  const summary = fs.readFileSync(env.GITHUB_STEP_SUMMARY, "utf8");
  assert.equal(summary, `${replaySummary(dir)}\n`);
  assert.match(summary, /changed-line misses: 100\.txt.*runs\/100\/artifacts\/12345/);
  assert.equal(JSON.parse(fs.readFileSync(path.join(dir, "comparison.dx"))).onMain, false);
  assert.throws(() => actionsContext(structuredClone(metadata), { ...env, DX_REVISION: env.GITHUB_SHA }), /provenance/);
  await assert.rejects(prepare({ ...env, DX_REVISION: "--invalid" }, []), /full commit SHAs/);
  await assert.rejects(prepare({ ...env, DX_BASE: "main\nmeasure=false" }, []), /full commit SHAs/);
});
