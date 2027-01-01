"use strict";

const assert = require("node:assert/strict");
const { execFileSync, spawn, spawnSync } = require("node:child_process");
const { generateKeyPairSync, sign } = require("node:crypto");
const { once } = require("node:events");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { createInterface } = require("node:readline");
const { test } = require("node:test");
const {
  MAC, LINUX, main, checkSource, compile, archive, unpack, records, authenticate, stage,
} = require("../package-prototype");

const revision = "a".repeat(40);

function temporary(t) {
  // Keep the path short enough for the CLI's private Unix sockets.
  const dir = fs.realpathSync(fs.mkdtempSync(path.join(os.tmpdir(), "cp-")));
  t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
  return dir;
}

test("builds need an exact clean pin, native target and explicit numeric Mac version", () => {
  const git = (status) => (_, [command]) => command === "rev-parse" ? revision : status;
  checkSource(revision, git(""));
  for (const [pin, dirty] of [[revision.slice(0, 8), ""], ["b".repeat(40), ""],
    [revision, " M tracked"], [revision, "?? new"]]) {
    assert.throws(() => checkSource(pin, git(dirty)), /clean checkout/);
  }
  assert.throws(() => main(["build", revision, "aarch64-unknown-linux-gnu", "out"]), /usage/);
  assert.throws(() => main(["build", revision, MAC, "out", "0.1.0-preview.1", "org.example.test",
    "b".repeat(40), "profile"]), /usage/);
  assert.throws(() => main(["verify", revision, LINUX, "out", "--unsigned"]), /usage/);
});

test("only an independently authenticated manifest and both matching hashes accept the bytes", (t) => {
  const dir = temporary(t);
  const delivery = path.join(dir, "package");
  fs.mkdirSync(delivery);
  const write = (name, value) => fs.writeFileSync(path.join(delivery, name), value);
  const key = path.join(dir, "trusted.pem");
  // Only synthetic bytes and ephemeral test keys. Never sign a build in automation.
  const { publicKey, privateKey } = generateKeyPairSync("ed25519");
  const trusted = publicKey.export({ type: "spki", format: "pem" });
  fs.writeFileSync(path.join(dir, "collective"), "synthetic payload", { mode: 0o755 });
  const bytes = execFileSync("/usr/bin/tar", ["-czf", "-", "-C", dir, "collective"]);
  const tools = { git: "git", cargo: "cargo", rustc: "rustc", node: "node", glibc: "glibc 2.36", tar: "tar", gzip: "gzip" };
  const inputs = { revision, target: LINUX, version: "0.1.0-preview.1", tools };
  const result = records(inputs, bytes);
  assert.deepEqual(records({ ...inputs, tools: Object.fromEntries(Object.entries(tools).reverse()) }, bytes), result);
  write(result.name, bytes);
  write("provenance.json", result.json);
  write("SHA256SUMS", result.sums);
  fs.writeFileSync(key, trusted);
  const check = () => authenticate(revision, LINUX, delivery, key);
  assert.throws(check, /missing or non-regular provenance\.json\.sig/);
  const signature = sign(null, result.json, privateKey);
  write("provenance.json.sig", signature);
  assert.deepEqual(check().bytes, bytes);
  assert.throws(() => authenticate("b".repeat(40), LINUX, delivery, key), /wrong revision/);
  assert.throws(() => authenticate(revision, MAC, delivery, key), /target/);
  fs.writeFileSync(key, generateKeyPairSync("ed25519").publicKey.export({ type: "spki", format: "pem" }));
  assert.throws(check, /signature/);
  fs.writeFileSync(key, trusted);
  write("provenance.json", Buffer.concat([result.json, Buffer.from(" ")]));
  assert.throws(check, /signature/);
  for (const change of [{ lab_usable: true }, { signing_status: "unsigned-fixture" }, { recipe: [] },
    { artifacts: [{ name: "../collective", sha256: "0".repeat(64) }] }]) {
    const altered = Buffer.from(`${JSON.stringify({ ...JSON.parse(result.json), ...change }, null, 2)}\n`);
    write("provenance.json", altered);
    write("provenance.json.sig", sign(null, altered, privateKey));
    assert.throws(check, /policy|mismatch/);
  }
  write("provenance.json", result.json);
  write("provenance.json.sig", signature);
  const other = Buffer.from("replacement");
  write("SHA256SUMS", records(inputs, other).sums);
  assert.throws(check, /mismatch/);
  write(result.name, other);
  const install = path.join(dir, "new");
  assert.throws(() => stage(revision, LINUX, delivery, key, install, []), /mismatch/);
  assert.ok(!fs.existsSync(install));
  write(result.name, bytes);
  write("SHA256SUMS", result.sums);
  stage(revision, LINUX, delivery, key, install, []);
  assert.equal(fs.readFileSync(path.join(install, "collective"), "utf8"), "synthetic payload");
  assert.throws(() => stage(revision, LINUX, delivery, key, install, []), /EEXIST/);
  write("trusted.pem", trusted);
  assert.throws(() => authenticate(revision, LINUX, delivery, path.join(delivery, "trusted.pem")), /independently/);
  assert.throws(check, /unexpected package/);
});

test("unsigned installed CLI refuses setup, reads only in memory, stops and reinstalls",
  { skip: !["darwin", "linux"].includes(process.platform) }, async (t) => {
    const dir = temporary(t);
    const { binary, debug, version } = compile([], { ...process.env, CARGO_PROFILE_DEV_DEBUG_ASSERTIONS: "true" });
    // Only a debug build honors COLLECTIVE_CONTROL_DIR. Never stop a live account.
    assert.equal(debug, true);
    const mac = process.platform === "darwin";
    const target = mac ? MAC : LINUX;
    const source = mac ? path.join(dir, "Collective.app") : binary;
    if (mac) {
      const folder = path.join(source, "Contents/MacOS");
      fs.mkdirSync(folder, { recursive: true });
      fs.copyFileSync(binary, path.join(folder, "collective"));
    }
    const file = path.join(dir, mac ? "unsigned-fixture.zip" : "unsigned-fixture.tar.gz");
    archive(target, source, file);
    const install = path.join(dir, "install");
    const home = path.join(dir, "home");
    fs.mkdirSync(home, { mode: 0o700 });
    fs.mkdirSync(install);
    const exe = unpack(target, file, install);
    const options = (role) => ({
      cwd: dir, timeout: 15000,
      env: { HOME: home, TMPDIR: dir, COLLECTIVE_CONTROL_DIR: path.join(dir, role) },
    });
    const run = (args, status = 0, input = "", role = "r") => {
      const result = spawnSync(exe, args, { ...options(role), encoding: "utf8", input });
      assert.equal(result.status, status, result.stderr);
      if (status) assert.equal(result.stdout, "");
      return result;
    };
    assert.equal(run(["--version"]).stdout, `collective ${version}\n`);
    assert.match(run(["--help"]).stdout, /DRAFT PUBLIC.*loopback only/);
    const paths = ["--store-dir", path.join(home, "account")];
    const enrollment = path.join(dir, "enrollment");
    if (!mac) paths.push("--enrollment-file", enrollment);
    assert.match(run(["storage", "init", ...paths], 1, "y\n").stderr, /in a terminal first/);
    assert.match(run(["storage", "init", "--yes", ...paths], 2).stderr, /valid storage options/);
    assert.ok(!fs.existsSync(enrollment) && !fs.existsSync(path.join(dir, "r")));
    const settings = JSON.stringify({
      executable: path.join(dir, "keepassxc"), collection_label: "Test",
      collection_path: "/org/freedesktop/secrets/collection/test", bus_address: `unix:path=${dir}/absent`,
    });
    if (!mac) fs.writeFileSync(enrollment, settings, { mode: 0o600 });
    const denied = run(["storage", "status", "--non-interactive", ...paths], 1);
    assert.match(denied.stderr, /^(Unsupported key service|Local protection unavailable|Cannot safely access account storage)\./);
    assert.match(run(["pin"], 2).stderr, /No connection attempted/);
    assert.deepEqual(fs.readdirSync(home), []);

    fs.mkdirSync(path.join(dir, "blog/posts"), { recursive: true });
    const post = path.join(dir, "blog/posts/hello-world.html");
    fs.writeFileSync(post, "Hello again\n");
    const publisher = spawn(exe, ["share", "./blog"], options("p"));
    const exit = once(publisher, "close");
    try {
      const lines = createInterface({ input: publisher.stdout });
      publisher.stdin.end("y\n");
      const { value: link } = await lines[Symbol.asyncIterator]().next();
      assert.match(link, /^collective:\/\/public\/[a-f0-9]+\?draft=1&name=blog&peer=127\.0\.0\.1:\d+$/);
      const reader = run(["join", link], 0, "ls\nls blog\nls blog/posts\nopen blog/posts/hello-world.html\nleave blog\n");
      assert.equal(reader.stdout, "blog\nposts/\nhello-world.html\nHello again\n");
      assert.match(reader.stderr, /No listener\. Sharing nothing\./);
      assert.match(reader.stderr, /VERIFIED/);
      assert.match(run(["open", "blog/posts/hello-world.html"], 1).stderr, /Not joined/);
      assert.match(run(["stop"]).stdout, /^Stopped\./);
      assert.match(run(["status"]).stdout, /Offline copies: none \| Donated: 0 B/);
      run(["stop"], 0, "", "p");
      assert.deepEqual(await exit, [0, null]);
    } finally {
      if (publisher.exitCode === null) publisher.kill();
      await exit;
    }
    fs.rmSync(install, { recursive: true });
    assert.equal(fs.readFileSync(post, "utf8"), "Hello again\n");
    fs.mkdirSync(install);
    assert.equal(unpack(target, file, install), exe);
    assert.equal(run(["--version"]).stdout, `collective ${version}\n`);
    assert.deepEqual(fs.readdirSync(home), []);
    if (!mac) assert.equal(fs.readFileSync(enrollment, "utf8"), settings);
  });
