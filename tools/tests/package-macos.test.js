"use strict";

const assert = require("node:assert/strict");
const { createHash } = require("node:crypto");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");
const { pack, verifyBundle } = require("../package-macos");
const { MAC, archive, unpack } = require("../package-prototype");

const bundle = "org.example.collective";
const team = "TEAMID1234";
const certificate = Buffer.from("not a signing certificate");
const identity = createHash("sha1").update(certificate).digest("hex");

test("packaging rejects ad hoc signing and wildcard bundle identifiers before touching files", () => {
  for (const [id, signer] of [[bundle, "-"], ["org.example.*", identity]]) {
    assert.throws(() => pack(["binary", "0.1.0", id, signer, "profile", "Out.app"]), /usage/);
  }
});

test("only a matching profile and verified private entitlements produce a bundle",
  { skip: process.platform !== "darwin" }, (t) => {
    const dir = fs.mkdtempSync(path.join(os.tmpdir(), "collective-pack-test-"));
    t.after(() => fs.rmSync(dir, { recursive: true, force: true }));
    const binary = path.join(dir, "collective");
    const profile = path.join(dir, "input");
    const app = path.join(dir, "Collective.app");
    fs.writeFileSync(binary, "test executable");
    fs.writeFileSync(profile, "profile bytes");
    const args = [binary, "0.1.0", bundle, identity, profile, app];

    // Keep the real plist parsing and file layout, not real signing credentials.
    let group = "other.*";
    let verified = false;
    let signed;
    function execute(tool, flags) {
      if (tool === "security") {
        assert.equal(fs.readFileSync(flags.at(-1), "utf8"), "profile bytes");
        return Buffer.from(`<plist version="1.0"><dict>
          <key>Platform</key><array><string>OSX</string></array>
          <key>ExpirationDate</key><date>2099-01-01T00:00:00Z</date>
          <key>DeveloperCertificates</key><array><data>${certificate.toString("base64")}</data></array>
          <key>Entitlements</key><dict>
            <key>com.apple.developer.team-identifier</key><string>${team}</string>
            <key>com.apple.application-identifier</key><string>${team}.${bundle}</string>
            <key>keychain-access-groups</key><array><string>${group}</string></array>
          </dict></dict></plist>`);
      }
      assert.equal(tool, "codesign");
      if (flags.includes("--sign")) {
        assert.equal(flags[flags.indexOf("--sign") + 1], identity);
        signed = fs.readFileSync(flags[flags.indexOf("--entitlements") + 1], "utf8");
        assert.ok(signed.includes(`<string>${team}.${bundle}.storage</string>`));
        assert.ok(!signed.includes("*"));
        const signature = path.join(flags.at(-1), "Contents/_CodeSignature");
        fs.mkdirSync(signature);
        fs.writeFileSync(path.join(signature, "CodeResources"), "fixture");
      } else if (flags.includes("--verify")) {
        assert.ok(flags.includes("--strict"));
        assert.ok(flags.some((flag) => flag.includes(`certificate leaf = H"${identity}"`)));
        verified = true;
      } else {
        assert.ok(flags.includes("--display"));
        return Buffer.from(signed);
      }
    }

    assert.throws(() => pack(args, execute), /private storage group/);
    group = `${team}.*`;
    const wrongSigner = args.with(3, "0".repeat(40));
    assert.throws(() => pack(wrongSigner, execute), /certificate not authorized/);
    assert.throws(() => pack(args, (tool, flags) => {
      const output = execute(tool, flags);
      return flags.includes("--display") ? Buffer.from(signed.replace(".storage", ".other")) : output;
    }), /signed entitlements differ/);
    assert.equal(fs.existsSync(app), false);
    verified = false;
    const metadata = pack(args, execute);
    assert.ok(verified);
    assert.equal(metadata.entitlements_sha256, createHash("sha256").update(signed).digest("hex"));
    assert.equal(metadata.keychain_access_group, `${team}.${bundle}.storage`);
    const contents = path.join(app, "Contents");
    assert.deepEqual(fs.readdirSync(path.join(contents, "MacOS")), ["collective"]);
    assert.ok(fs.readFileSync(path.join(contents, "Info.plist"), "utf8").includes(bundle));
    assert.equal(fs.readFileSync(path.join(contents, "embedded.provisionprofile"), "utf8"), "profile bytes");
    assert.throws(() => pack(args, execute), /new output path/);

    const zip = path.join(dir, "unsigned-fixture.zip");
    const install = path.join(dir, "install");
    archive(MAC, app, zip);
    fs.mkdirSync(install);
    unpack(MAC, zip, install);
    const restored = path.join(install, "Collective.app");
    assert.equal(fs.readFileSync(path.join(restored, "Contents/_CodeSignature/CodeResources"), "utf8"), "fixture");
    assert.deepEqual(verifyBundle(restored, "0.1.0", bundle, identity, execute), metadata);
    assert.throws(() => verifyBundle(restored, "0.1.1", bundle, identity, execute), /version/);
    group = "other.*";
    assert.throws(() => verifyBundle(restored, "0.1.0", bundle, identity, execute), /private storage group/);
  });
