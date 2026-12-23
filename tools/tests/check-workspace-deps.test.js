"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { describe, it } = require("node:test");

const REPO_ROOT = path.resolve(__dirname, "..", "..");
const CHECKER_BIN = path.join(REPO_ROOT, "tools", "check-workspace-deps");
const CHECK_SCRIPT = path.join(REPO_ROOT, "tools", "check");

function writeFile(filePath, content) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, content, "utf8");
}

function withTempWorkspace(fn) {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "collective-ws-test-"));
  const wsDir = path.join(tmpRoot, "workspace");
  const extDir = path.join(tmpRoot, "external");
  fs.mkdirSync(wsDir, { recursive: true });
  fs.mkdirSync(extDir, { recursive: true });

  function addExternalCrate(name, opts = {}) {
    const dir = path.join(extDir, opts.dirName || name);
    const deps = opts.dependencies || {};
    const features = opts.features || {};
    const lines = [
      "[workspace]",
      "",
      "[package]",
      `name = ${JSON.stringify(name)}`,
      `version = ${JSON.stringify(opts.version || "0.1.0")}`,
      'edition = "2024"',
      "",
    ];
    if (Object.keys(deps).length > 0) {
      lines.push("[dependencies]");
      for (const [k, v] of Object.entries(deps)) {
        lines.push(`${k} = ${v}`);
      }
      lines.push("");
    }
    if (Object.keys(features).length > 0) {
      lines.push("[features]");
      for (const [k, v] of Object.entries(features)) {
        lines.push(`${k} = ${JSON.stringify(v)}`);
      }
      lines.push("");
    }
    writeFile(path.join(dir, "Cargo.toml"), lines.join("\n"));
    writeFile(path.join(dir, "src", "lib.rs"), opts.libRs || "pub fn marker() {}\n");
    return dir;
  }

  function addCrate(name, opts = {}) {
    const relDir = opts.relDir || path.join("crates", name);
    const dir = path.join(wsDir, relDir);
    const kind = opts.kind ?? "implementation";
    const runtime = opts.runtime ?? "deterministic";
    const lines = [
      "[package]",
      `name = ${JSON.stringify(name)}`,
      `version = ${JSON.stringify(opts.version || "0.1.0")}`,
      'edition = "2024"',
    ];
    if (opts.publish === false) {
      lines.push("publish = false");
    }
    if (opts.packageExtra) {
      lines.push(opts.packageExtra);
    }
    lines.push("");

    if (!opts.omitMetadata) {
      lines.push("[package.metadata.collective]");
      if (kind !== undefined && kind !== null) {
        lines.push(`kind = ${JSON.stringify(kind)}`);
      }
      if (runtime !== undefined && runtime !== null) {
        lines.push(`runtime = ${JSON.stringify(runtime)}`);
      }
      lines.push("");
    }

    if (opts.extraToml) {
      lines.push(opts.extraToml, "");
    }

    if (opts.lintsToml !== undefined) {
      if (opts.lintsToml) {
        lines.push(opts.lintsToml, "");
      }
    } else {
      lines.push("[lints]", "workspace = true", "");
    }

    writeFile(path.join(dir, "Cargo.toml"), lines.join("\n"));

    if (!opts.omitReadme) {
      const readmeContent =
        opts.readmeContent !== undefined
          ? opts.readmeContent
          : `# ${name}\n\nSingle-responsibility test crate.\n`;
      writeFile(path.join(dir, "README.md"), readmeContent);
    }

    const wantBin =
      opts.hasBin !== undefined ? opts.hasBin : kind === "binary";
    const wantLib =
      opts.hasLib !== undefined ? opts.hasLib : kind !== "binary";

    if (wantLib) {
      const defaultLib =
        runtime === "no_std"
          ? "#![no_std]\n\nextern crate alloc;\n\npub fn ok() -> u32 {\n    1\n}\n"
          : "pub fn ok() -> u32 {\n    1\n}\n";
      writeFile(path.join(dir, "src", "lib.rs"), opts.libRs ?? defaultLib);
    }
    if (wantBin) {
      writeFile(path.join(dir, "src", "main.rs"), opts.mainRs ?? "fn main() {}\n");
    }
    if (opts.extraFiles) {
      for (const [relFile, content] of Object.entries(opts.extraFiles)) {
        writeFile(path.join(dir, relFile), content);
      }
    }
    return { dir, relDir };
  }

  function writeRootCargo(opts = {}) {
    const members = opts.members || [];
    const lines = [
      "[workspace]",
      `members = ${JSON.stringify(members)}`,
    ];
    if (opts.defaultMembers !== undefined) {
      lines.push(`default-members = ${JSON.stringify(opts.defaultMembers)}`);
    }
    lines.push('resolver = "2"', "");
    if (opts.workspaceDeps) {
      lines.push("[workspace.dependencies]", opts.workspaceDeps, "");
    }
    if (opts.workspaceLintsToml !== undefined) {
      if (opts.workspaceLintsToml) {
        lines.push(opts.workspaceLintsToml, "");
      }
    } else {
      lines.push(
        "[workspace.lints.rust]",
        'unsafe_code = "forbid"',
        'unused_must_use = "deny"',
        "",
        "[workspace.lints.clippy]",
        'disallowed_types = "deny"',
        'disallowed_methods = "deny"',
        'disallowed_macros = "deny"',
        ""
      );
    }
    writeFile(path.join(wsDir, "Cargo.toml"), lines.join("\n"));
  }

  function generateLockfile() {
    const res = spawnSync(
      "cargo",
      [
        "generate-lockfile",
        "--offline",
        "--manifest-path",
        path.join(wsDir, "Cargo.toml"),
      ],
      { encoding: "utf8" }
    );
    if (res.status !== 0) {
      throw new Error(
        `cargo generate-lockfile failed:\n${res.stdout}\n${res.stderr}`
      );
    }
  }

  function runChecker() {
    return spawnSync(
      CHECKER_BIN,
      ["--manifest-path", path.join(wsDir, "Cargo.toml")],
      { encoding: "utf8" }
    );
  }

  try {
    fn({
      tmpRoot,
      wsDir,
      extDir,
      addExternalCrate,
      addCrate,
      writeRootCargo,
      generateLockfile,
      runChecker,
    });
  } finally {
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

function assertPasses(res, context = "") {
  assert.equal(
    res.status,
    0,
    `expected check-workspace-deps to pass${context ? ` (${context})` : ""}, got status ${res.status}:\nSTDOUT:\n${res.stdout}\nSTDERR:\n${res.stderr}`
  );
}

function assertFailsWith(res, pattern, context = "") {
  assert.notEqual(
    res.status,
    0,
    `expected check-workspace-deps to fail${context ? ` (${context})` : ""}, but it passed:\nSTDOUT:\n${res.stdout}\nSTDERR:\n${res.stderr}`
  );
  const combined = `${res.stdout}\n${res.stderr}`;
  assert.match(
    combined,
    pattern,
    `expected diagnostic matching ${pattern}${context ? ` (${context})` : ""}, got:\n${combined}`
  );
}

describe("tools/check-workspace-deps", () => {
  it("passes cleanly on an empty workspace", () => {
    withTempWorkspace(({ writeRootCargo, runChecker }) => {
      writeRootCargo({ members: [], defaultMembers: [] });
      assertPasses(runChecker(), "empty workspace");
    });
  });

  it("passes on a full ADR 0007 multi-tier workspace with feature isolation", () => {
    withTempWorkspace(
      ({ addExternalCrate, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
        const tokioDir = addExternalCrate("tokio");
        const hyperDir = addExternalCrate("hyper");
        const httpDir = addExternalCrate("http");
        const getrandomDir = addExternalCrate("getrandom");
        const artiDir = addExternalCrate("arti-client");
        const torProtoDir = addExternalCrate("tor-proto");
        const fuserDir = addExternalCrate("fuser");
        const sharedExtDir = addExternalCrate("shared-ext", {
          dependencies: {
            tokio: `{ path = ${JSON.stringify(tokioDir)}, optional = true }`,
          },
          features: {
            default: [],
            "with-tokio": ["dep:tokio"],
          },
        });

        addCrate("collective-runtime", {
          kind: "kit",
          runtime: "deterministic",
          libRs: [
            '// Mentioning #[allow(unsafe_code)] in a comment is fine.',
            'pub const NOTE: &str = "#[allow(unsafe_code)]";',
            'pub const RAW: &str = r#"#![allow(unsafe_code)]"#;',
            "pub fn ok() -> u32 { 1 }",
            "",
          ].join("\n"),
        });
        addCrate("collective-object", {
          kind: "contract",
          runtime: "no_std",
        });
        addCrate("collective-storage", {
          kind: "contract",
          runtime: "deterministic",
          extraToml: [
            "[dependencies]",
            "collective-object = { workspace = true }",
            "collective-runtime = { workspace = true }",
          ].join("\n"),
        });
        addCrate("collective-transport", {
          kind: "contract",
          runtime: "deterministic",
          extraToml: [
            "[dependencies]",
            "collective-runtime = { workspace = true }",
          ].join("\n"),
        });
        addCrate("collective-host", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: [
            "[dependencies]",
            "collective-object = { workspace = true }",
            "collective-runtime = { workspace = true }",
            "collective-storage = { workspace = true }",
            "collective-transport = { workspace = true }",
            `shared-ext = { path = ${JSON.stringify(sharedExtDir)}, default-features = false }`,
            "",
            "[dev-dependencies]",
            // ADR 0007 explicitly scopes deterministic getrandom ban to (normal/build).
            `getrandom = { path = ${JSON.stringify(getrandomDir)} }`,
          ].join("\n"),
          extraFiles: {
            "tests/host_test.rs": "#[test]\nfn smoke() { assert_eq!(1, 1); }\n",
          },
        });
        addCrate("collective-sim", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: [
            "[dependencies]",
            "collective-object = { workspace = true }",
            "collective-runtime = { workspace = true }",
            "collective-storage = { workspace = true }",
            "collective-transport = { workspace = true }",
          ].join("\n"),
        });
        addCrate("collective-tokio", {
          kind: "implementation",
          runtime: "io",
          extraToml: [
            "[dependencies]",
            "collective-runtime = { workspace = true }",
            `tokio = { path = ${JSON.stringify(tokioDir)} }`,
            // Enables shared-ext/with-tokio in io crate; must NOT falsely trip collective-host.
            `shared-ext = { path = ${JSON.stringify(sharedExtDir)}, features = ["with-tokio"] }`,
          ].join("\n"),
        });
        addCrate("collective-http", {
          kind: "implementation",
          runtime: "io",
          extraToml: [
            "[dependencies]",
            "collective-runtime = { workspace = true }",
            "collective-transport = { workspace = true }",
            `hyper = { path = ${JSON.stringify(hyperDir)} }`,
            `http = { path = ${JSON.stringify(httpDir)} }`,
          ].join("\n"),
        });
        addCrate("collective-tor", {
          kind: "implementation",
          runtime: "isolated",
          extraToml: [
            "[dependencies]",
            "collective-runtime = { workspace = true }",
            "collective-transport = { workspace = true }",
            `arti-client = { path = ${JSON.stringify(artiDir)} }`,
            `tor-proto = { path = ${JSON.stringify(torProtoDir)} }`,
          ].join("\n"),
        });
        addCrate("collective-mount", {
          kind: "implementation",
          runtime: "isolated",
          extraToml: [
            "[dependencies]",
            "collective-object = { workspace = true }",
            "collective-runtime = { workspace = true }",
            "collective-storage = { workspace = true }",
            `fuser = { path = ${JSON.stringify(fuserDir)} }`,
          ].join("\n"),
        });
        addCrate("collective-cli", {
          kind: "binary",
          runtime: "io",
          extraToml: [
            "[dependencies]",
            "collective-host = { path = '../collective-host' }",
            "collective-tokio = { path = '../collective-tokio' }",
            "collective-http = { path = '../collective-http' }",
            "collective-tor = { path = '../collective-tor', optional = true }",
            "collective-mount = { path = '../collective-mount', optional = true }",
            "",
            "[features]",
            "default = []",
            'tor = ["dep:collective-tor"]',
            'mount = ["dep:collective-mount"]',
          ].join("\n"),
          extraFiles: {
            "tests/cli_integration.rs": "#[test]\nfn cli_ok() {}\n",
          },
        });
        addCrate("collective-sim-cli", {
          kind: "binary",
          runtime: "io",
          extraToml: [
            "[dependencies]",
            "collective-host = { path = '../collective-host' }",
            "collective-sim = { path = '../collective-sim' }",
          ].join("\n"),
        });
        addCrate("collective-parity", {
          kind: "binary",
          runtime: "io",
          publish: false,
          extraToml: [
            "[dependencies]",
            "collective-host = { path = '../collective-host' }",
            "collective-sim = { path = '../collective-sim' }",
            "collective-tokio = { path = '../collective-tokio' }",
            "collective-http = { path = '../collective-http' }",
          ].join("\n"),
        });

        const defaultMembers = [
          "crates/collective-runtime",
          "crates/collective-object",
          "crates/collective-storage",
          "crates/collective-transport",
          "crates/collective-host",
          "crates/collective-sim",
          "crates/collective-tokio",
          "crates/collective-http",
          "crates/collective-cli",
          "crates/collective-sim-cli",
          "crates/collective-parity",
        ];
        writeRootCargo({
          members: [
            ...defaultMembers,
            "crates/collective-tor",
            "crates/collective-mount",
          ],
          defaultMembers,
          workspaceDeps: [
            'collective-object = { path = "crates/collective-object" }',
            'collective-runtime = { path = "crates/collective-runtime" }',
            'collective-storage = { path = "crates/collective-storage" }',
            'collective-transport = { path = "crates/collective-transport" }',
          ].join("\n"),
        });
        generateLockfile();
        assertPasses(runChecker(), "full ADR 0007 topology");
      }
    );
  });

  it("rejects missing or invalid [package.metadata.collective] fields", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("missing-meta", { omitMetadata: true });
      addCrate("bad-kind", { kind: "service", runtime: "deterministic" });
      addCrate("bad-runtime", { kind: "kit", runtime: "async" });
      writeRootCargo({
        members: ["crates/missing-meta", "crates/bad-kind", "crates/bad-runtime"],
        defaultMembers: [
          "crates/missing-meta",
          "crates/bad-kind",
          "crates/bad-runtime",
        ],
      });
      const res = runChecker();
      assertFailsWith(res, /missing \[package\.metadata\.collective\]/);
      assertFailsWith(res, /invalid or missing \[package\.metadata\.collective\]\.kind/);
      assertFailsWith(res, /invalid or missing \[package\.metadata\.collective\]\.runtime/);
    });
  });

  it("rejects missing [lints] workspace = true (even when spoofed in comments/strings)", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("no-lints", {
        kind: "kit",
        runtime: "deterministic",
        packageExtra: 'description = """\n[lints]\nworkspace = true\n"""',
        lintsToml: "# [lints]\n# workspace = true",
      });
      writeRootCargo({
        members: ["crates/no-lints"],
        defaultMembers: ["crates/no-lints"],
      });
      assertFailsWith(runChecker(), /must declare \[lints\] workspace = true/);
    });
  });

  it("rejects forbidden catch-all crate names", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("collective-core", { kind: "contract", runtime: "deterministic" });
      addCrate("collective_util", { kind: "kit", runtime: "deterministic" });
      writeRootCargo({
        members: ["crates/collective-core", "crates/collective_util"],
        defaultMembers: ["crates/collective-core", "crates/collective_util"],
      });
      const res = runChecker();
      assertFailsWith(res, /collective-core.*catch-all crate name is forbidden/);
      assertFailsWith(res, /collective_util.*catch-all crate name is forbidden/);
    });
  });

  it("rejects missing or empty crate README.md", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("no-readme", { kind: "kit", runtime: "deterministic", omitReadme: true });
      addCrate("empty-readme", {
        kind: "kit",
        runtime: "deterministic",
        readmeContent: "   \n\t\n",
      });
      writeRootCargo({
        members: ["crates/no-readme", "crates/empty-readme"],
        defaultMembers: ["crates/no-readme", "crates/empty-readme"],
      });
      const res = runChecker();
      assertFailsWith(res, /no-readme.*missing non-empty.*README\.md/);
      assertFailsWith(res, /empty-readme.*missing non-empty.*README\.md/);
    });
  });

  it("enforces strict lib/bin target separation", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("bad-bin", {
        kind: "binary",
        runtime: "io",
        hasBin: true,
        hasLib: true,
      });
      addCrate("bad-impl", {
        kind: "implementation",
        runtime: "deterministic",
        hasLib: true,
        hasBin: true,
      });
      writeRootCargo({
        members: ["crates/bad-bin", "crates/bad-impl"],
        defaultMembers: ["crates/bad-bin", "crates/bad-impl"],
      });
      const res = runChecker();
      assertFailsWith(res, /bad-bin.*binary.*never a lib target/);
      assertFailsWith(res, /bad-impl.*implementation.*never a bin target/);
    });
  });

  it("rejects local clippy.toml / .clippy.toml inside or above no_std/deterministic crates", () => {
    withTempWorkspace(({ wsDir, addCrate, writeRootCargo, runChecker }) => {
      addCrate("det-a", {
        kind: "kit",
        runtime: "deterministic",
        extraFiles: { "clippy.toml": "disallowed-types = []\n" },
      });
      addCrate("nostd-b", {
        kind: "contract",
        runtime: "no_std",
        extraFiles: { ".clippy.toml": "disallowed-types = []\n" },
      });
      writeFile(path.join(wsDir, "crates", "clippy.toml"), "disallowed-types = []\n");
      writeRootCargo({
        members: ["crates/det-a", "crates/nostd-b"],
        defaultMembers: ["crates/det-a", "crates/nostd-b"],
      });
      const res = runChecker();
      assertFailsWith(res, /det-a.*forbidden local Clippy config/);
      assertFailsWith(res, /nostd-b.*forbidden local Clippy config/);
      assertFailsWith(res, /forbidden intermediate Clippy config.*crates\/clippy\.toml/);
    });
  });

  it("rejects unsafe_code overrides in Cargo.toml, Rust attributes, or root workspace lints", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("toml-override", {
        kind: "kit",
        runtime: "deterministic",
        lintsToml: '[lints.rust]\nunsafe_code = "allow"',
      });
      addCrate("attr-override", {
        kind: "contract",
        runtime: "no_std",
        libRs: "#![no_std]\n#![allow(unsafe_code)]\npub fn x() {}\n",
      });
      writeRootCargo({
        members: ["crates/toml-override", "crates/attr-override"],
        defaultMembers: ["crates/toml-override", "crates/attr-override"],
        workspaceLintsToml: '[workspace.lints.rust]\nunsafe_code = "warn"',
      });
      const res = runChecker();
      assertFailsWith(res, /must not override \[lints\.rust\] unsafe_code/);
      assertFailsWith(res, /forbidden unsafe_code lint override.*lib\.rs:2/);
      assertFailsWith(res, /root Cargo\.toml must declare \[workspace\.lints\.rust\] unsafe_code = "forbid"/);
    });
  });

  it("rejects sibling implementation edges, Cargo renames, dev/build/target bypasses, kit deps, and binary deps", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("collective-runtime", { kind: "kit", runtime: "deterministic" });
      addCrate("bad-kit", {
        kind: "kit",
        runtime: "deterministic",
        extraToml: "[dev-dependencies]\ncollective-runtime = { path = '../collective-runtime' }",
      });
      addCrate("impl-a", { kind: "implementation", runtime: "deterministic" });
      addCrate("impl-b", {
        kind: "implementation",
        runtime: "deterministic",
        extraToml: "[dependencies]\nsneaky = { package = 'impl-a', path = '../impl-a' }",
      });
      addCrate("impl-dev-bypass", {
        kind: "implementation",
        runtime: "deterministic",
        extraToml: "[dev-dependencies]\nimpl-a = { path = '../impl-a' }",
      });
      addCrate("impl-build-bypass", {
        kind: "implementation",
        runtime: "deterministic",
        extraToml:
          "[target.'cfg(target_os = \"windows\")'.build-dependencies]\nimpl-a = { path = '../impl-a' }",
      });
      addCrate("bad-contract", {
        kind: "contract",
        runtime: "deterministic",
        extraToml: "[dependencies]\nimpl-a = { path = '../impl-a' }",
      });
      addCrate("app-bin", { kind: "binary", runtime: "io" });
      addCrate("dep-on-bin", {
        kind: "binary",
        runtime: "io",
        extraToml: "[dev-dependencies]\napp-bin = { path = '../app-bin' }",
      });

      const members = [
        "crates/collective-runtime",
        "crates/bad-kit",
        "crates/impl-a",
        "crates/impl-b",
        "crates/impl-dev-bypass",
        "crates/impl-build-bypass",
        "crates/bad-contract",
        "crates/app-bin",
        "crates/dep-on-bin",
      ];
      writeRootCargo({ members, defaultMembers: members });

      const res = runChecker();
      assertFailsWith(res, /bad-kit.*kind = "kit".*zero workspace dependencies/);
      assertFailsWith(res, /impl-b.*impl-a.*renamed as sneaky.*sibling implementation/);
      assertFailsWith(res, /impl-dev-bypass.*\[dev-dependencies\].*sibling implementation/);
      assertFailsWith(res, /impl-build-bypass.*build-dependencies.*sibling implementation/);
      assertFailsWith(res, /bad-contract.*kind = "contract".*depend only on contract and kit/);
      assertFailsWith(res, /dep-on-bin.*no crate may depend on kind = "binary"/);
    });
  });

  it("rejects direct and transitive collective-storage <-> collective-transport edges", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("collective-storage", {
        kind: "contract",
        runtime: "deterministic",
        extraToml: "[dependencies]\ncollective-transport = { path = '../collective-transport' }",
      });
      addCrate("collective-transport", {
        kind: "contract",
        runtime: "deterministic",
      });
      const members = [
        "crates/collective-storage",
        "crates/collective-transport",
      ];
      writeRootCargo({ members, defaultMembers: members });
      assertFailsWith(
        runChecker(),
        /collective-storage and collective-transport must remain mutually independent/
      );
    });

    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("collective-storage", { kind: "contract", runtime: "deterministic" });
      addCrate("bridge-contract", {
        kind: "contract",
        runtime: "deterministic",
        extraToml: "[dependencies]\ncollective-storage = { path = '../collective-storage' }",
      });
      addCrate("collective-transport", {
        kind: "contract",
        runtime: "deterministic",
        extraToml: "[dependencies]\nbridge-contract = { path = '../bridge-contract' }",
      });
      const members = [
        "crates/collective-storage",
        "crates/bridge-contract",
        "crates/collective-transport",
      ];
      writeRootCargo({ members, defaultMembers: members });
      assertFailsWith(
        runChecker(),
        /transitive dependency forbidden: collective-transport -> bridge-contract -> collective-storage/
      );
    });
  });

  it("rejects collective-cli -> collective-sim and collective-sim-cli -> io/isolated implementations", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("collective-sim", { kind: "implementation", runtime: "deterministic" });
      addCrate("collective-http", { kind: "implementation", runtime: "io" });
      addCrate("collective-tor", { kind: "implementation", runtime: "isolated" });
      addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: "[dependencies]\ncollective-sim = { path = '../collective-sim' }",
      });
      addCrate("collective-sim-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          "collective-http = { path = '../collective-http' }",
          "collective-tor = { path = '../collective-tor', optional = true }",
          "[features]",
          "default = []",
          'tor = ["dep:collective-tor"]',
        ].join("\n"),
      });
      const defaultMembers = [
        "crates/collective-sim",
        "crates/collective-http",
        "crates/collective-cli",
        "crates/collective-sim-cli",
      ];
      writeRootCargo({
        members: [...defaultMembers, "crates/collective-tor"],
        defaultMembers,
      });
      const res = runChecker();
      assertFailsWith(res, /collective-cli may never depend on collective-sim/);
      assertFailsWith(res, /collective-sim-cli may never depend on runtime = "io" implementation/);
      assertFailsWith(res, /collective-sim-cli may never depend on runtime = "isolated" implementation/);
    });
  });

  it("rejects runtime tier violations, non-optional/default isolated wiring, and isolated crates in default-members", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("det-dep", { kind: "kit", runtime: "deterministic" });
      addCrate("bad-nostd", {
        kind: "contract",
        runtime: "no_std",
        extraToml: "[dependencies]\ndet-dep = { path = '../det-dep' }",
      });
      addCrate("io-contract", { kind: "contract", runtime: "io" });
      addCrate("bad-det", {
        kind: "implementation",
        runtime: "deterministic",
        extraToml: "[dependencies]\nio-contract = { path = '../io-contract' }",
      });
      addCrate("iso-contract", { kind: "contract", runtime: "isolated" });
      addCrate("bad-io-impl", {
        kind: "implementation",
        runtime: "io",
        extraToml: "[dependencies]\niso-contract = { path = '../iso-contract', optional = true }",
      });
      addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          "iso-contract = { path = '../iso-contract', optional = true }",
          "[features]",
          'default = ["indirect"]',
          'indirect = ["tor"]',
          'tor = ["dep:iso-contract"]',
        ].join("\n"),
      });
      addCrate("non-opt-bin", {
        kind: "binary",
        runtime: "io",
        extraToml: "[dependencies]\niso-contract = { path = '../iso-contract' }",
      });

      const allMembers = [
        "crates/det-dep",
        "crates/bad-nostd",
        "crates/io-contract",
        "crates/bad-det",
        "crates/iso-contract",
        "crates/bad-io-impl",
        "crates/collective-cli",
        "crates/non-opt-bin",
      ];
      // Omitting defaultMembers leaves iso-contract in workspace_default_members!
      writeRootCargo({ members: allMembers });

      const res = runChecker();
      assertFailsWith(res, /bad-nostd.*runtime = "no_std" crate may depend only on runtime = "no_std"/);
      assertFailsWith(res, /bad-det.*runtime = "deterministic" crate may depend only on no_std and deterministic/);
      assertFailsWith(res, /bad-io-impl.*non-binary runtime = "io" crate may not depend on runtime = "isolated"/);
      assertFailsWith(res, /collective-cli.*"tor" feature must not be enabled by default/);
      assertFailsWith(res, /collective-cli.*enables runtime = "isolated" crate "iso-contract" via default features/);
      assertFailsWith(res, /non-opt-bin.*only via an optional normal dependency/);
      assertFailsWith(res, /iso-contract.*runtime = "isolated" crate must be excluded from workspace\.default-members/);
    });
  });

  it("rejects forbidden sim/tokio/tor/http features on no_std and deterministic crates", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("det-feat", {
        kind: "implementation",
        runtime: "deterministic",
        extraToml: "[features]\nsim = []\ntokio = []\ntor = []\nhttp = []",
      });
      writeRootCargo({
        members: ["crates/det-feat"],
        defaultMembers: ["crates/det-feat"],
      });
      const res = runChecker();
      assertFailsWith(res, /forbidden Cargo feature "sim"/);
      assertFailsWith(res, /forbidden Cargo feature "tokio"/);
      assertFailsWith(res, /forbidden Cargo feature "tor"/);
      assertFailsWith(res, /forbidden Cargo feature "http"/);
    });
  });

  it("rejects forbidden transitive external crates in no_std and deterministic crates with cargo tree chains", () => {
    withTempWorkspace(
      ({ addExternalCrate, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
        const tokioDir = addExternalCrate("tokio");
        const hyperDir = addExternalCrate("hyper");
        const randDir = addExternalCrate("rand");
        const getrandomDir = addExternalCrate("getrandom");
        const rusqliteDir = addExternalCrate("rusqlite");
        const helperHyperDir = addExternalCrate("helper-hyper", {
          dependencies: {
            hyper: `{ path = ${JSON.stringify(hyperDir)} }`,
          },
        });

        addCrate("bad-nostd", {
          kind: "contract",
          runtime: "no_std",
          extraToml: `[dependencies]\nrand = { path = ${JSON.stringify(randDir)} }`,
        });
        addCrate("det-transitive", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: [
            "[dependencies]",
            `helper-hyper = { path = ${JSON.stringify(helperHyperDir)} }`,
            `getrandom = { path = ${JSON.stringify(getrandomDir)} }`,
          ].join("\n"),
        });
        addCrate("det-dev-tokio", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: `[dev-dependencies]\ntokio = { path = ${JSON.stringify(tokioDir)} }`,
        });
        addCrate("det-opt-rusqlite", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: [
            "[dependencies]",
            `rusqlite = { path = ${JSON.stringify(rusqliteDir)}, optional = true }`,
            "[features]",
            "default = []",
            'extra = ["dep:rusqlite"]',
          ].join("\n"),
        });
        addCrate("det-win-tokio", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: [
            '[target.\'cfg(target_os = "windows")\'.dependencies]',
            `tokio = { path = ${JSON.stringify(tokioDir)} }`,
          ].join("\n"),
        });
        addCrate("det-build-getrandom", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: `[build-dependencies]\ngetrandom = { path = ${JSON.stringify(getrandomDir)} }`,
        });

        const members = [
          "crates/bad-nostd",
          "crates/det-transitive",
          "crates/det-dev-tokio",
          "crates/det-opt-rusqlite",
          "crates/det-win-tokio",
          "crates/det-build-getrandom",
        ];
        writeRootCargo({ members, defaultMembers: members });
        generateLockfile();

        const res = runChecker();
        assertFailsWith(res, /bad-nostd.*external crate "rand" is forbidden/);
        assertFailsWith(res, /det-transitive.*external crate "hyper" is forbidden[\s\S]*helper-hyper/);
        assertFailsWith(res, /det-transitive.*external crate "getrandom" is forbidden/);
        assertFailsWith(res, /det-dev-tokio.*external crate "tokio" is forbidden[\s\S]*cargo tree -p det-dev-tokio/);
        assertFailsWith(res, /det-opt-rusqlite.*external crate "rusqlite" is forbidden/);
        assertFailsWith(res, /det-win-tokio.*external crate "tokio" is forbidden/);
        assertFailsWith(res, /det-build-getrandom.*external crate "getrandom" is forbidden/);
      }
    );
  });

  it("fails clearly in Pass 2 when Cargo.lock is missing on a non-empty workspace", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("collective-runtime", { kind: "kit", runtime: "deterministic" });
      writeRootCargo({
        members: ["crates/collective-runtime"],
        defaultMembers: ["crates/collective-runtime"],
      });
      assertFailsWith(
        runChecker(),
        /cargo metadata --format-version 1 --locked failed/
      );
    });
  });

  it("rejects arti-*/tor-* and OS mount crates outside isolated crates and non-default binary features", () => {
    withTempWorkspace(
      ({ addExternalCrate, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
        const artiDir = addExternalCrate("arti-client");
        const torDir = addExternalCrate("tor-proto");
        const fuserDir = addExternalCrate("fuser");

        addCrate("collective-http", {
          kind: "implementation",
          runtime: "io",
          extraToml: `[dependencies]\narti-client = { path = ${JSON.stringify(artiDir)} }`,
        });
        addCrate("collective-storage-fs", {
          kind: "implementation",
          runtime: "io",
          extraToml: `[dependencies]\nfuser = { path = ${JSON.stringify(fuserDir)} }`,
        });
        addCrate("collective-cli", {
          kind: "binary",
          runtime: "io",
          extraToml: `[dev-dependencies]\narti-client = { path = ${JSON.stringify(artiDir)} }`,
        });
        addCrate("collective-sim-cli", {
          kind: "binary",
          runtime: "io",
          extraToml: [
            "[dependencies]",
            `tor-proto = { path = ${JSON.stringify(torDir)}, optional = true }`,
            "[features]",
            "default = []",
            'opt = ["dep:tor-proto"]',
          ].join("\n"),
        });
        addCrate("collective-tor", {
          kind: "implementation",
          runtime: "isolated",
          extraToml: `[dependencies]\nfuser = { path = ${JSON.stringify(fuserDir)} }`,
        });
        addCrate("collective-mount", {
          kind: "implementation",
          runtime: "isolated",
          extraToml: `[dependencies]\narti-client = { path = ${JSON.stringify(artiDir)} }`,
        });

        const defaultMembers = [
          "crates/collective-http",
          "crates/collective-storage-fs",
          "crates/collective-cli",
          "crates/collective-sim-cli",
        ];
        writeRootCargo({
          members: [
            ...defaultMembers,
            "crates/collective-tor",
            "crates/collective-mount",
          ],
          defaultMembers,
        });
        generateLockfile();

        const res = runChecker();
        assertFailsWith(res, /collective-http.*external crate "arti-client" is forbidden/);
        assertFailsWith(res, /collective-storage-fs.*external crate "fuser" is forbidden/);
        assertFailsWith(res, /collective-cli.*external crate "arti-client" must not be enabled/);
        assertFailsWith(res, /collective-sim-cli.*external crate "tor-proto" is forbidden/);
        assertFailsWith(res, /collective-tor.*OS mount crate "fuser" is forbidden/);
        assertFailsWith(res, /collective-mount.*Tor\/Arti crate "arti-client" is forbidden/);
      }
    );
  });

  it("runs tools/check end-to-end on a populated workspace with no_std, dual-pass Clippy, and isolated crate exclusion", () => {
    withTempWorkspace(({ wsDir, addCrate, writeRootCargo, generateLockfile }) => {
      // Copy tools/check, tools/check-workspace-deps, Clippy configs, and markdownlint config
      // (without tools/tests to avoid recursive invocation).
      fs.copyFileSync(
        path.join(REPO_ROOT, ".markdownlint-cli2.jsonc"),
        path.join(wsDir, ".markdownlint-cli2.jsonc")
      );
      fs.copyFileSync(
        path.join(REPO_ROOT, "clippy.toml"),
        path.join(wsDir, "clippy.toml")
      );
      fs.mkdirSync(path.join(wsDir, "tools", "lints", "edge"), { recursive: true });
      fs.copyFileSync(
        path.join(REPO_ROOT, "tools", "lints", "edge", "clippy.toml"),
        path.join(wsDir, "tools", "lints", "edge", "clippy.toml")
      );
      fs.copyFileSync(CHECK_SCRIPT, path.join(wsDir, "tools", "check"));
      fs.chmodSync(path.join(wsDir, "tools", "check"), 0o755);
      fs.copyFileSync(CHECKER_BIN, path.join(wsDir, "tools", "check-workspace-deps"));
      fs.chmodSync(path.join(wsDir, "tools", "check-workspace-deps"), 0o755);

      const obj = addCrate("collective-object", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "#![no_std]",
          "",
          "extern crate alloc;",
          "",
          "use alloc::vec;",
          "use alloc::vec::Vec;",
          "",
          "pub fn bytes() -> Vec<u8> {",
          "    vec![42]",
          "}",
          "",
          "#[cfg(test)]",
          "mod tests {",
          "    use super::bytes;",
          "",
          "    #[test]",
          "    fn check_bytes() {",
          "        assert_eq!(bytes(), [42]);",
          "    }",
          "}",
          "",
        ].join("\n"),
      });

      const rt = addCrate("collective-runtime", {
        kind: "kit",
        runtime: "deterministic",
        libRs: [
          "use std::collections::BTreeMap;",
          "",
          "pub fn table() -> BTreeMap<u32, u32> {",
          "    BTreeMap::new()",
          "}",
          "",
        ].join("\n"),
      });

      addCrate("collective-http", {
        kind: "implementation",
        runtime: "io",
        extraToml: "[dependencies]\ncollective-runtime = { path = '../collective-runtime' }",
        libRs: [
          "use std::collections::HashMap;",
          "",
          "pub fn edge_map() -> HashMap<u32, u32> {",
          "    let _ = collective_runtime::table();",
          "    HashMap::new()",
          "}",
          "",
        ].join("\n"),
      });

      // compile_error! proves ./tools/check never compiles runtime = "isolated" crates
      // even when collective-cli wires collective-tor behind a non-default feature.
      addCrate("collective-tor", {
        kind: "implementation",
        runtime: "isolated",
        extraToml: "[dependencies]\ncollective-runtime = { path = '../collective-runtime' }",
        libRs: 'compile_error!("isolated crate must not be built by default ./tools/check");\n',
      });

      addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          "collective-object = { path = '../collective-object' }",
          "collective-http = { path = '../collective-http' }",
          "collective-tor = { path = '../collective-tor', optional = true }",
          "",
          "[features]",
          "default = []",
          'tor = ["dep:collective-tor"]',
        ].join("\n"),
        mainRs: [
          "fn main() {",
          "    let _ = collective_object::bytes();",
          "    let _ = collective_http::edge_map();",
          "}",
          "",
        ].join("\n"),
      });

      const defaultMembers = [
        "crates/collective-object",
        "crates/collective-runtime",
        "crates/collective-http",
        "crates/collective-cli",
      ];
      writeRootCargo({
        members: [...defaultMembers, "crates/collective-tor"],
        defaultMembers,
      });
      generateLockfile();

      const runToolsCheck = () =>
        spawnSync(path.join(wsDir, "tools", "check"), [], {
          cwd: wsDir,
          encoding: "utf8",
        });

      const passRes = runToolsCheck();
      assert.equal(
        passRes.status,
        0,
        `expected tools/check to pass on valid workspace:\nSTDOUT:\n${passRes.stdout}\nSTDERR:\n${passRes.stderr}`
      );

      // Strict Clippy pass must reject HashMap in runtime = "deterministic".
      const rtLibPath = path.join(rt.dir, "src", "lib.rs");
      const origRtLib = fs.readFileSync(rtLibPath, "utf8");
      writeFile(
        rtLibPath,
        [
          "use std::collections::HashMap;",
          "",
          "pub fn table() -> HashMap<u32, u32> {",
          "    HashMap::new()",
          "}",
          "",
        ].join("\n")
      );
      const clippyFail = runToolsCheck();
      assert.notEqual(clippyFail.status, 0, "expected strict Clippy pass to reject HashMap");
      assert.match(
        `${clippyFail.stdout}\n${clippyFail.stderr}`,
        /disallowed type.*HashMap/
      );
      writeFile(rtLibPath, origRtLib);

      // #![no_std] check must reject std usage in runtime = "no_std".
      const objLibPath = path.join(obj.dir, "src", "lib.rs");
      writeFile(
        objLibPath,
        [
          "#![no_std]",
          "",
          "extern crate alloc;",
          "",
          "pub fn now() -> std::time::Instant {",
          "    std::time::Instant::now()",
          "}",
          "",
        ].join("\n")
      );
      const noStdFail = runToolsCheck();
      assert.notEqual(noStdFail.status, 0, "expected no_std check to reject std::time::Instant");
      assert.match(
        `${noStdFail.stdout}\n${noStdFail.stderr}`,
        /failed to resolve: use of (unresolved|undeclared) crate or module `std`|cannot find/
      );
    });
  });
});
