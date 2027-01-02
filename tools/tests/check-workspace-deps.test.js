"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { describe, it } = require("node:test");

const REPO_ROOT = path.resolve(__dirname, "..", "..");
const CHECKER_BIN = path.join(REPO_ROOT, "tools", "check-workspace-deps");
const LINK_CHECKER_BIN = path.join(REPO_ROOT, "tools", "check-markdown-links");
const CHECK_SCRIPT = path.join(REPO_ROOT, "tools", "check");
const DOC_LINKS =
  "[External](./docs/external/README.md)\n[Internal](./docs/internal/README.md)\n";

function writeFile(filePath, content) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, content, "utf8");
}

function withTempWorkspace(fn) {
  const tmpRoot = fs.mkdtempSync(path.join(os.tmpdir(), "collective-ws-test-"));
  const wsDir = path.join(tmpRoot, "workspace");
  const catalogPath = path.join(wsDir, "crates", "README.md");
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
      let defaultReadme = `# ${name}\n\n`;
      if (!opts.omitMetadata) {
        const metaLines = [];
        if (typeof kind === "string") {
          metaLines.push(`- **Kind:** \`${kind}\``);
        }
        if (typeof runtime === "string") {
          metaLines.push(`- **Runtime:** \`${runtime}\``);
        }
        if (metaLines.length > 0) {
          defaultReadme += `${metaLines.join("\n")}\n\n`;
        }
      }
      defaultReadme += "Single-responsibility test crate.\n\n";
      defaultReadme += opts.readmeLinks ?? DOC_LINKS;
      const readmeContent =
        opts.readmeContent !== undefined ? opts.readmeContent : defaultReadme;
      writeFile(path.join(dir, "README.md"), readmeContent);
    }

    writeFile(
      path.join(dir, "AGENTS.md"),
      `# ${name}\n\n${opts.agentsLinks ?? DOC_LINKS}`
    );
    for (const area of ["external", "internal"]) {
      writeFile(path.join(dir, "docs", area, "README.md"), `# ${name} ${area}\n`);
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
    if (opts.extraRootToml) {
      lines.push(opts.extraRootToml, "");
    }
    writeFile(path.join(wsDir, "Cargo.toml"), lines.join("\n"));

    const catalog = ["# Workspace crates", ""];
    for (const member of members) {
      const dir = member.split(path.sep).join("/");
      if (dir.startsWith("crates/")) {
        const crate = dir.slice("crates/".length);
        catalog.push(`- [${crate}](./${crate}/README.md)`);
      }
    }
    writeFile(catalogPath, `${catalog.join("\n")}\n`);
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
      catalogPath,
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
  it("checks the catalog even on an empty workspace", () => {
    withTempWorkspace(({ catalogPath, writeRootCargo, runChecker }) => {
      writeRootCargo({ members: [], defaultMembers: [] });
      assertPasses(runChecker(), "empty workspace");
      writeFile(catalogPath, "[Removed](./removed/README.md)\n");
      assertFailsWith(runChecker(), /removed.*does not match any workspace member/);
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

  it("accepts crate documentation links to directories or their README indexes", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      const directories = "[External](./docs/external/)\n[Internal](./docs/internal/)\n";
      const indexes = [
        "[External][api] and [Internal](docs/internal/README.md#layout)",
        "",
        "[api]: ./docs/external/README.md",
        "",
      ].join("\n");
      addCrate("one", { agentsLinks: directories, readmeLinks: indexes });
      addCrate("two", { agentsLinks: indexes, readmeLinks: directories });
      const members = ["crates/one", "crates/two"];
      writeRootCargo({ members, defaultMembers: members });
      generateLockfile();
      assertPasses(runChecker());
    });
  });

  it("requires non-empty regular crate AGENTS.md and documentation index files", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      const missing = addCrate("missing");
      const empty = addCrate("empty");
      const linked = addCrate("linked");
      const files = ["AGENTS.md", "docs/external/README.md", "docs/internal/README.md"];
      for (const file of files) {
        fs.unlinkSync(path.join(missing.dir, file));
        writeFile(path.join(empty.dir, file), " \n\t\n");
        fs.unlinkSync(path.join(linked.dir, file));
        fs.symlinkSync(path.join(linked.dir, "README.md"), path.join(linked.dir, file));
      }
      const members = [missing.relDir, empty.relDir, linked.relDir];
      writeRootCargo({ members, defaultMembers: members });
      const res = runChecker();
      assert.notEqual(res.status, 0);
      for (const member of members) {
        for (const file of files) {
          const expected = `missing non-empty ${path.join(member, file)}`;
          assert.ok(res.stderr.includes(expected), `expected ${expected}:\n${res.stderr}`);
        }
      }
    });
  });

  it("ignores non-local, commented and fenced links in crate AGENTS.md and README.md", () => {
    withTempWorkspace(({ wsDir, addCrate, writeRootCargo, runChecker }) => {
      const internal = path.join(wsDir, "crates", "partial", "docs", "internal");
      addCrate("partial", {
        agentsLinks: "[Internal](./docs/internal/) [Other](../hidden/docs/external/)\n",
        readmeLinks: [
          "[External](./docs/external/)",
          "[Remote](https://example.org/docs/internal/)",
          `[Absolute](<${internal}>)`,
          "",
        ].join("\n"),
      });
      addCrate("hidden", {
        agentsLinks: "[External](./docs/external/)\n<!-- [Internal](./docs/internal/) -->\n",
        readmeLinks: [
          "[Internal](./docs/internal/)",
          "",
          "```md",
          "[External](./docs/external/README.md)",
          "```",
          "",
        ].join("\n"),
      });
      const members = ["crates/partial", "crates/hidden"];
      writeRootCargo({ members, defaultMembers: members });
      const res = runChecker();
      assertFailsWith(res, /partial.*AGENTS\.md: missing relative Markdown link to docs\/external/);
      assertFailsWith(res, /partial.*README\.md: missing relative Markdown link to docs\/internal/);
      assertFailsWith(res, /hidden.*AGENTS\.md: missing relative Markdown link to docs\/internal/);
      assertFailsWith(res, /hidden.*README\.md: missing relative Markdown link to docs\/external/);
    });
  });

  it("enforces crate README Kind and Runtime metadata matching Cargo.toml", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      addCrate("good-crate", {
        kind: "contract",
        runtime: "no_std",
        readmeContent: [
          "# good-crate",
          "",
          "    <!--",
          "",
          "Inline `<!--` does not mask real metadata below.",
          "",
          "- **Kind:** `contract` <!-- ADR 0007 -->",
          "- **Runtime:** `no_std`",
          "",
          "```markdown",
          "- **Kind:** `binary`",
          "- **Runtime:** `io`",
          "```",
          "",
          "- ```markdown",
          "  - **Kind:** `kit`",
          "  - **Runtime:** `deterministic`",
          "  ```",
          "",
          "> 10. Quoted ordered-list continuation fence",
          ">",
          ">     ~~~markdown",
          ">     - **Kind:** `binary`",
          ">     - **Runtime:** `io`",
          ">     ~~~",
          "",
          "<!--",
          "- **Kind:** `implementation`",
          "- **Runtime:** `isolated`",
          "-->",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      writeRootCargo({
        members: ["crates/good-crate"],
        defaultMembers: ["crates/good-crate"],
      });
      generateLockfile();
      assertPasses(
        runChecker(),
        "matching README metadata ignoring fenced code blocks and HTML comments"
      );
    });

    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("missing-meta", {
        kind: "kit",
        runtime: "deterministic",
        readmeContent: `# missing-meta\n\nNo metadata lines.\n\n${DOC_LINKS}`,
      });
      addCrate("commented-meta", {
        kind: "contract",
        runtime: "no_std",
        readmeContent: [
          "# commented-meta",
          "",
          "<!--",
          "- **Kind:** `contract`",
          "- **Runtime:** `no_std`",
          "-->",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      addCrate("pending-ref-commented-meta", {
        kind: "contract",
        runtime: "no_std",
        readmeContent: [
          "# pending-ref-commented-meta",
          "",
          "[id]:",
          "<!--",
          "",
          "- **Kind:** `contract`",
          "- **Runtime:** `no_std`",
          "-->",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      addCrate("inline-commented-meta", {
        kind: "kit",
        runtime: "deterministic",
        readmeContent: [
          "# inline-commented-meta",
          "",
          "<!-- - **Kind:** `kit` -->",
          "<!-- - **Runtime:** `deterministic` -->",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      addCrate("noncanonical-meta", {
        kind: "contract",
        runtime: "no_std",
        readmeContent: [
          "# noncanonical-meta",
          "",
          "- **`kind`:** `contract`",
          "- **`runtime`:** `no_std`",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      addCrate("mismatched-meta", {
        kind: "implementation",
        runtime: "deterministic",
        readmeContent: [
          "# mismatched-meta",
          "",
          "- **Kind:** `contract`",
          "- **Runtime:** `io`",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      addCrate("duplicate-meta", {
        kind: "kit",
        runtime: "deterministic",
        readmeContent: [
          "# duplicate-meta",
          "",
          "- **Kind:** `kit`",
          "- **Kind:** `contract`",
          "- **Runtime:** `deterministic`",
          "- **Runtime:** `io`",
          "",
          DOC_LINKS,
        ].join("\n"),
      });
      const members = [
        "crates/missing-meta",
        "crates/commented-meta",
        "crates/pending-ref-commented-meta",
        "crates/inline-commented-meta",
        "crates/noncanonical-meta",
        "crates/mismatched-meta",
        "crates/duplicate-meta",
      ];
      writeRootCargo({ members, defaultMembers: members });

      const res = runChecker();
      assertFailsWith(
        res,
        /missing-meta.*missing metadata line "- \*\*Kind:\*\* `kit`"/
      );
      assertFailsWith(
        res,
        /missing-meta.*missing metadata line "- \*\*Runtime:\*\* `deterministic`"/
      );
      assertFailsWith(
        res,
        /commented-meta.*missing metadata line "- \*\*Kind:\*\* `contract`"/
      );
      assertFailsWith(
        res,
        /commented-meta.*missing metadata line "- \*\*Runtime:\*\* `no_std`"/
      );
      assertFailsWith(
        res,
        /pending-ref-commented-meta.*missing metadata line "- \*\*Kind:\*\* `contract`"/
      );
      assertFailsWith(
        res,
        /pending-ref-commented-meta.*missing metadata line "- \*\*Runtime:\*\* `no_std`"/
      );
      assertFailsWith(
        res,
        /inline-commented-meta.*missing metadata line "- \*\*Kind:\*\* `kit`"/
      );
      assertFailsWith(
        res,
        /inline-commented-meta.*missing metadata line "- \*\*Runtime:\*\* `deterministic`"/
      );
      assertFailsWith(
        res,
        /noncanonical-meta.*missing metadata line "- \*\*Kind:\*\* `contract`"/
      );
      assertFailsWith(
        res,
        /noncanonical-meta.*missing metadata line "- \*\*Runtime:\*\* `no_std`"/
      );
      assertFailsWith(
        res,
        /mismatched-meta.*declares Kind = "contract".*kind = "implementation"/
      );
      assertFailsWith(
        res,
        /mismatched-meta.*declares Runtime = "io".*runtime = "deterministic"/
      );
      assertFailsWith(
        res,
        /duplicate-meta.*declares multiple "- \*\*Kind:\*\*"/
      );
      assertFailsWith(
        res,
        /duplicate-meta.*declares multiple "- \*\*Runtime:\*\*"/
      );
    });
  });

  it("requires a non-empty regular crates/README.md", () => {
    withTempWorkspace(({ wsDir, catalogPath, addCrate, writeRootCargo, runChecker }) => {
      writeRootCargo({ members: [addCrate("one").relDir] });
      const required = /missing non-empty crates\/README\.md/;
      const copy = path.join(wsDir, "copy.md");
      fs.renameSync(catalogPath, copy);
      assertFailsWith(runChecker(), required, "missing catalog");
      writeFile(catalogPath, "  \n\t\n");
      assertFailsWith(runChecker(), required, "blank catalog");
      fs.unlinkSync(catalogPath);
      fs.symlinkSync(copy, catalogPath);
      assertFailsWith(runChecker(), required, "symlinked catalog");
    });
  });

  it("matches catalog links to member directories under crates/ only", () => {
    withTempWorkspace(({ catalogPath, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      const members = [
        addCrate("one").relDir,
        addCrate("two", { relDir: "crates/group/second" }).relDir,
        addCrate("other", { relDir: "packages/other" }).relDir,
      ];
      writeRootCargo({ members });
      generateLockfile();
      writeFile(
        catalogPath,
        [
          "# Workspace crates",
          "",
          "| Crate | Link |",
          "| --- | --- |",
          "| one | [`one`](./one/README.md) |",
          "| two | [Second][two] |",
          "",
          "[two]: group/%73econd/README.md#overview",
          "",
          "[Project](../README.md) [API](./one/docs/external/README.md)",
          "",
        ].join("\n")
      );
      assertPasses(runChecker(), "complete catalog without root AGENTS.md");
    });
  });

  it("reports missing members and stale inline and reference links in crates/README.md", () => {
    withTempWorkspace(({ catalogPath, addCrate, writeRootCargo, runChecker }) => {
      writeRootCargo({ members: [addCrate("one").relDir, addCrate("two").relDir] });
      writeFile(
        catalogPath,
        [
          "# Workspace crates",
          "",
          "- [One](./one/README.md)",
          "- [Ghost](./ghost/README.md)",
          "- [Removed][stale]",
          "",
          "[stale]: removed/README.md",
          "",
        ].join("\n")
      );
      const res = runChecker();
      assertFailsWith(
        res,
        /crates\/README\.md: missing relative Markdown link to workspace member "two" \(two\/README\.md\)/
      );
      assertFailsWith(
        res,
        /crates\/README\.md:4: crate README link "\.\/ghost\/README\.md" .*does not match any workspace member/
      );
      assertFailsWith(
        res,
        /crates\/README\.md:7: crate README link "removed\/README\.md" .*does not match any workspace member/
      );
    });
  });

  it("ignores non-relative, commented and fenced catalog links", () => {
    withTempWorkspace(({ catalogPath, addCrate, writeRootCargo, runChecker }) => {
      const hidden = addCrate("hidden");
      writeRootCargo({ members: [addCrate("visible").relDir, hidden.relDir] });
      writeFile(
        catalogPath,
        [
          "[Visible][ref]",
          "[Remote](https://example.org/hidden/README.md)",
          `[Absolute](<${path.join(hidden.dir, "README.md")}>)`,
          "<!-- [Hidden](./hidden/README.md) -->",
          "- ```markdown",
          "  [Hidden](./hidden/README.md)",
          "  [Example](./example/README.md)",
          "  ```",
          "",
          "[ref]:",
          "    ./visible/README.md",
          "",
          "[id]:",
          "<!--",
          "",
          "[Hidden](hidden/README.md)",
          "[Removed](removed/README.md)",
          "-->",
          "",
        ].join("\n")
      );
      const res = runChecker();
      assertFailsWith(res, /missing relative Markdown link to workspace member "hidden"/);
      assert.doesNotMatch(res.stderr, /visible|removed|example/);
    });
  });

  it("requires an active relative catalog link in root AGENTS.md when present", () => {
    withTempWorkspace(({ wsDir, catalogPath, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      writeRootCargo({ members: [addCrate("one").relDir] });
      generateLockfile();
      const agentsPath = path.join(wsDir, "AGENTS.md");
      writeFile(
        agentsPath,
        [
          "[One](./crates/one/README.md)",
          `[Absolute](<${catalogPath}>)`,
          "<!-- [Catalog](./crates/README.md) -->",
          "```md",
          "[Catalog](./crates/README.md)",
          "```",
          "",
        ].join("\n")
      );
      assertFailsWith(runChecker(), /AGENTS\.md: missing relative Markdown link to crates\/README\.md/);
      writeFile(agentsPath, "[Workspace crates](./crates/README.md)\n");
      assertPasses(runChecker(), "catalog link without individual member links");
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

  it("rejects runtime tier violations, non-optional/default isolated wiring, non-cli isolated wiring, and isolated crates in default-members", () => {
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
      addCrate("iso-other", { kind: "contract", runtime: "isolated" });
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
          "iso-other = { path = '../iso-other' }",
          "[features]",
          'default = ["indirect"]',
          'indirect = ["tor"]',
          'tor = ["dep:iso-contract"]',
        ].join("\n"),
      });
      addCrate("collective-parity", {
        kind: "binary",
        runtime: "io",
        publish: false,
        extraToml: [
          "[dependencies]",
          "iso-contract = { path = '../iso-contract', optional = true }",
          "[features]",
          "default = []",
          'tor = ["dep:iso-contract"]',
        ].join("\n"),
      });

      const allMembers = [
        "crates/det-dep",
        "crates/bad-nostd",
        "crates/io-contract",
        "crates/bad-det",
        "crates/iso-contract",
        "crates/iso-other",
        "crates/bad-io-impl",
        "crates/collective-cli",
        "crates/collective-parity",
      ];
      // Omitting defaultMembers leaves iso-contract in workspace_default_members!
      writeRootCargo({ members: allMembers });

      const res = runChecker();
      assertFailsWith(res, /bad-nostd.*runtime = "no_std" crate may depend only on runtime = "no_std"/);
      assertFailsWith(res, /bad-det.*runtime = "deterministic" crate may depend only on no_std and deterministic/);
      assertFailsWith(res, /bad-io-impl.*non-binary runtime = "io" crate may not depend on runtime = "isolated"/);
      assertFailsWith(res, /collective-cli.*"tor" feature must not be enabled by default/);
      assertFailsWith(res, /collective-cli.*enables runtime = "isolated" crate "iso-contract" via default features/);
      assertFailsWith(res, /collective-cli.*iso-other.*only via an optional normal dependency/);
      assertFailsWith(res, /collective-parity.*only collective-cli may wire runtime = "isolated"/);
      assertFailsWith(res, /iso-contract.*runtime = "isolated" crate must be excluded from workspace\.default-members/);
    });
  });

  it("rejects [patch.crates-io] version-only workspace edges (including optional) while allowing genuinely external same-named crates", () => {
    // Failing case: version-only dependencies redirected to workspace members via [patch.crates-io]
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      addCrate("impl-a", { kind: "implementation", runtime: "deterministic" });
      addCrate("io-contract", { kind: "contract", runtime: "io" });
      addCrate("impl-b", {
        kind: "implementation",
        runtime: "deterministic",
        extraToml: [
          "[dependencies]",
          'impl-a = { version = "0.1.0", optional = true }',
          'io-contract = "0.1.0"',
          "",
          "[features]",
          "default = []",
          'opt = ["dep:impl-a"]',
        ].join("\n"),
      });

      const members = [
        "crates/impl-a",
        "crates/io-contract",
        "crates/impl-b",
      ];
      writeRootCargo({
        members,
        defaultMembers: members,
        extraRootToml: [
          "[patch.crates-io]",
          'impl-a = { path = "crates/impl-a" }',
          'io-contract = { path = "crates/io-contract" }',
        ].join("\n"),
      });
      generateLockfile();

      const res = runChecker();
      assertFailsWith(res, /impl-b.*impl-a.*sibling implementation/);
      assertFailsWith(
        res,
        /impl-b.*io-contract.*runtime = "deterministic" crate may depend only on no_std and deterministic/
      );
    });

    // Passing case: genuinely external crate with the same name as a workspace member
    withTempWorkspace(
      ({ addExternalCrate, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
        const extSameNameDir = addExternalCrate("impl-a", { version: "0.2.0" });
        addCrate("impl-a", { kind: "implementation", runtime: "deterministic" });
        addCrate("impl-b", {
          kind: "implementation",
          runtime: "deterministic",
          extraToml: `[dependencies]\nimpl-a = { path = ${JSON.stringify(extSameNameDir)} }`,
        });

        const members = ["crates/impl-a", "crates/impl-b"];
        writeRootCargo({ members, defaultMembers: members });
        generateLockfile();
        assertPasses(runChecker(), "external same-named crate is not a workspace member");
      }
    );
  });

  it("enforces unconditional #![no_std] on runtime = \"no_std\" library targets from Cargo metadata", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, runChecker }) => {
      addCrate("missing-nostd", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "// #![no_std]",
          'pub const FAKE: &str = "#![no_std]";',
          'pub fn leak() -> std::io::Result<Vec<u8>> { std::fs::read("x") }',
          "",
        ].join("\n"),
      });
      addCrate("stringify-nostd", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "pub const NOTE: &str = stringify!(#![no_std]);",
          'pub fn leak() -> std::io::Result<Vec<u8>> { std::fs::read("x") }',
          "",
        ].join("\n"),
      });
      addCrate("doc-stringify-nostd", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "#![doc = stringify!(#![no_std])]",
          'pub fn leak() -> std::io::Result<Vec<u8>> { std::fs::read("x") }',
          "",
        ].join("\n"),
      });
      addCrate("after-outer-nostd", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "#[allow(dead_code)]",
          "pub const NOTE: &str = stringify!(#![no_std]);",
          "",
        ].join("\n"),
      });
      addCrate("cfg-nostd", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "#![cfg_attr(not(test), no_std)]",
          "pub fn ok() -> u32 { 1 }",
          "",
        ].join("\n"),
      });
      addCrate("custom-lib-nostd", {
        kind: "contract",
        runtime: "no_std",
        hasLib: false,
        extraToml: '[lib]\npath = "src/custom_lib.rs"',
        extraFiles: {
          "src/custom_lib.rs": "pub fn ok() -> u32 { 1 }\n",
        },
      });
      const members = [
        "crates/missing-nostd",
        "crates/stringify-nostd",
        "crates/doc-stringify-nostd",
        "crates/after-outer-nostd",
        "crates/cfg-nostd",
        "crates/custom-lib-nostd",
      ];
      writeRootCargo({ members, defaultMembers: members });

      const res = runChecker();
      assertFailsWith(res, /missing-nostd.*must unconditionally declare #!\[no_std\]/);
      assertFailsWith(res, /stringify-nostd.*must unconditionally declare #!\[no_std\]/);
      assertFailsWith(res, /doc-stringify-nostd.*must unconditionally declare #!\[no_std\]/);
      assertFailsWith(res, /after-outer-nostd.*must unconditionally declare #!\[no_std\]/);
      assertFailsWith(res, /cfg-nostd.*must unconditionally declare #!\[no_std\]/);
      assertFailsWith(
        res,
        /custom-lib-nostd.*custom_lib\.rs.*must unconditionally declare #!\[no_std\]/
      );
    });

    // Leading inner attributes and inner doc comments before #![no_std] remain valid.
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      addCrate("valid-leading-nostd", {
        kind: "contract",
        runtime: "no_std",
        libRs: [
          "//! Crate documentation.",
          "#![allow(dead_code)]",
          "#![no_std]",
          "pub fn ok() -> u32 { 1 }",
          "",
        ].join("\n"),
      });
      writeRootCargo({
        members: ["crates/valid-leading-nostd"],
        defaultMembers: ["crates/valid-leading-nostd"],
      });
      generateLockfile();
      assertPasses(runChecker(), "leading inner doc comment and inner attribute before #![no_std]");
    });
  });

  it("allows optional non-default isolated adapter wiring with a custom library target name and preserves manifest keys for default-feature checks", () => {
    // Passing case 1: custom [lib] name without dependency rename
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      addCrate("collective-tor", {
        kind: "implementation",
        runtime: "isolated",
        extraToml: '[lib]\nname = "tor_adapter"',
      });
      addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          'collective-tor = { path = "../collective-tor", optional = true }',
          "",
          "[features]",
          "default = []",
          'tor = ["dep:collective-tor"]',
        ].join("\n"),
      });
      writeRootCargo({
        members: ["crates/collective-cli", "crates/collective-tor"],
        defaultMembers: ["crates/collective-cli"],
      });
      generateLockfile();
      assertPasses(runChecker(), "optional isolated adapter with custom [lib] name");
    });

    // Passing case 2: custom [lib] name combined with explicit dependency rename
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      addCrate("collective-tor", {
        kind: "implementation",
        runtime: "isolated",
        extraToml: '[lib]\nname = "tor_adapter"',
      });
      addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          'my-tor = { package = "collective-tor", path = "../collective-tor", optional = true }',
          "",
          "[features]",
          "default = []",
          'tor = ["dep:my-tor"]',
        ].join("\n"),
      });
      writeRootCargo({
        members: ["crates/collective-cli", "crates/collective-tor"],
        defaultMembers: ["crates/collective-cli"],
      });
      generateLockfile();
      assertPasses(runChecker(), "optional isolated adapter with custom [lib] name and rename");
    });

    // Failing case: custom [lib] name activated via default features through [patch.crates-io]
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      addCrate("collective-tor", {
        kind: "implementation",
        runtime: "isolated",
        extraToml: '[lib]\nname = "tor_adapter"',
      });
      addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          'collective-tor = { version = "0.1.0", optional = true }',
          "",
          "[features]",
          'default = ["dep:collective-tor"]',
        ].join("\n"),
      });
      writeRootCargo({
        members: ["crates/collective-cli", "crates/collective-tor"],
        defaultMembers: ["crates/collective-cli"],
        extraRootToml: [
          "[patch.crates-io]",
          'collective-tor = { path = "crates/collective-tor" }',
        ].join("\n"),
      });
      generateLockfile();
      assertFailsWith(
        runChecker(),
        /collective-cli.*enables runtime = "isolated" crate "collective-tor" via default features/,
        "custom [lib] name enabled via default features"
      );
    });
  });

  it("restricts storage parity hooks to the non-shipping parity dev-dependency", () => {
    withTempWorkspace(({ addCrate, writeRootCargo, generateLockfile, runChecker }) => {
      const storage = "collective-storage-fs";
      const feature = '[features]\nparity-harness = []';
      const binary = { kind: "binary", runtime: "io", publish: false };
      const disk = 'package = "collective-storage-fs", path = "../collective-storage-fs"';
      const dependency = `disk = { ${disk}, features = ["parity-harness"] }`;
      const configure = (name, extraToml, features = feature) => {
        const members = [
          addCrate(storage, { runtime: "io", extraToml: features }).relDir,
          addCrate(name, { ...binary, extraToml }).relDir,
        ];
        writeRootCargo({ members, defaultMembers: members });
        generateLockfile();
        return runChecker();
      };
      const dev = `[target.'cfg(unix)'.dev-dependencies]\n${dependency}`;
      assertPasses(configure("collective-parity", dev));
      assertFailsWith(configure("collective-cli", dev), /collective-cli.*parity-harness/);
      for (const table of ["dependencies", "build-dependencies"]) {
        assertFailsWith(
          configure("collective-parity", `[${table}]\n${dependency}`),
          /collective-parity.*parity-harness/
        );
      }
      const forwarded = [
        "[dependencies]",
        `disk = { ${disk}, optional = true }`,
        "[features]",
        'forward = ["disk?/parity-harness"]',
      ].join("\n");
      assertFailsWith(configure("collective-cli", forwarded), /collective-cli.*parity-harness/);
      const indirect = `${feature}\ndefault = ["indirect"]\nindirect = ["parity-harness"]`;
      assertFailsWith(configure("collective-parity", dev, indirect), /parity-harness.*default/);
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

  it("rejects arti-*/tor-* and OS mount crates outside their owning isolated adapters and non-default collective-cli features", () => {
    withTempWorkspace(
      ({ addExternalCrate, addCrate, writeRootCargo, generateLockfile, runChecker }) => {
        const artiDir = addExternalCrate("arti-client");
        const torDir = addExternalCrate("tor-proto");
        const fuserDir = addExternalCrate("fuser");
        const helperTorDir = addExternalCrate("helper-tor", {
          dependencies: {
            "tor-proto": `{ path = ${JSON.stringify(torDir)} }`,
          },
        });
        const helperMountDir = addExternalCrate("helper-mount", {
          dependencies: {
            fuser: `{ path = ${JSON.stringify(fuserDir)} }`,
          },
        });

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
        addCrate("collective-parity", {
          kind: "binary",
          runtime: "io",
          publish: false,
          extraToml: [
            "[dependencies]",
            `arti-client = { path = ${JSON.stringify(artiDir)}, optional = true }`,
            "[features]",
            "default = []",
            'tor = ["dep:arti-client"]',
          ].join("\n"),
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
        // A third isolated crate may import neither Tor/Arti nor OS-mount families (direct or transitive).
        addCrate("collective-third-isolated", {
          kind: "implementation",
          runtime: "isolated",
          extraToml: [
            "[dependencies]",
            `arti-client = { path = ${JSON.stringify(artiDir)} }`,
            `helper-tor = { path = ${JSON.stringify(helperTorDir)} }`,
            `helper-mount = { path = ${JSON.stringify(helperMountDir)} }`,
          ].join("\n"),
        });

        const defaultMembers = [
          "crates/collective-http",
          "crates/collective-storage-fs",
          "crates/collective-cli",
          "crates/collective-parity",
          "crates/collective-sim-cli",
        ];
        writeRootCargo({
          members: [
            ...defaultMembers,
            "crates/collective-tor",
            "crates/collective-mount",
            "crates/collective-third-isolated",
          ],
          defaultMembers,
        });
        generateLockfile();

        const res = runChecker();
        assertFailsWith(res, /collective-http.*external crate "arti-client" is forbidden/);
        assertFailsWith(res, /collective-storage-fs.*external crate "fuser" is forbidden/);
        assertFailsWith(res, /collective-cli.*external crate "arti-client" must not be enabled/);
        assertFailsWith(res, /collective-parity.*external crate "arti-client" may be wired behind non-default features only in collective-cli/);
        assertFailsWith(res, /collective-sim-cli.*external crate "tor-proto" is forbidden/);
        assertFailsWith(res, /collective-tor.*OS mount crate "fuser" is forbidden/);
        assertFailsWith(res, /collective-mount.*Tor\/Arti crate "arti-client" is forbidden/);
        assertFailsWith(res, /collective-third-isolated.*Tor\/Arti crate "arti-client" is forbidden/);
        assertFailsWith(res, /collective-third-isolated.*Tor\/Arti crate "tor-proto" is forbidden[\s\S]*helper-tor/);
        assertFailsWith(res, /collective-third-isolated.*OS mount crate "fuser" is forbidden[\s\S]*helper-mount/);
      }
    );
  });

  function installToolsCheck(wsDir) {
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
    fs.copyFileSync(
      LINK_CHECKER_BIN,
      path.join(wsDir, "tools", "check-markdown-links")
    );
    fs.chmodSync(path.join(wsDir, "tools", "check-markdown-links"), 0o755);
    fs.copyFileSync(
      path.join(REPO_ROOT, "tools", "check-doc-indexes"),
      path.join(wsDir, "tools", "check-doc-indexes")
    );
    fs.chmodSync(path.join(wsDir, "tools", "check-doc-indexes"), 0o755);
    writeFile(path.join(wsDir, "docs/adrs/README.md"), "# Decisions\n");
    writeFile(path.join(wsDir, "scorecard/records/README.md"), "# Experiments\n");
    fs.copyFileSync(CHECKER_BIN, path.join(wsDir, "tools", "check-workspace-deps"));
    fs.chmodSync(path.join(wsDir, "tools", "check-workspace-deps"), 0o755);
  }

  it("runs tools/check end-to-end on a populated workspace with no_std, dual-pass Clippy, and safe optional feature selection", () => {
    withTempWorkspace(({ wsDir, addExternalCrate, addCrate, writeRootCargo, generateLockfile }) => {
      installToolsCheck(wsDir);

      // External transitive heavy dependency containing compile_error! proves
      // tools/check detects transitive optional heavy deps via resolved metadata/tree.
      const artiDir = addExternalCrate("arti-client", {
        libRs: 'compile_error!("transitive heavy dependency must not be built by default ./tools/check");\n',
      });
      const helperTorDir = addExternalCrate("helper-tor", {
        dependencies: {
          "arti-client": `{ path = ${JSON.stringify(artiDir)} }`,
        },
        libRs: [
          "pub fn use_tor() {",
          "    arti_client::marker();",
          "}",
          "",
        ].join("\n"),
      });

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

      const cli = addCrate("collective-cli", {
        kind: "binary",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          "collective-object = { path = '../collective-object' }",
          "collective-http = { path = '../collective-http' }",
          "collective-tor = { path = '../collective-tor', optional = true }",
          `helper-tor = { path = ${JSON.stringify(helperTorDir)}, optional = true }`,
          "",
          "[features]",
          "default = []",
          'tor = ["dep:collective-tor"]',
          'tor-helper = ["dep:helper-tor"]',
          "extra = []",
        ].join("\n"),
        mainRs: [
          "#[cfg(feature = \"extra\")]",
          "fn extra_helper() -> bool {",
          "    true",
          "}",
          "",
          "fn main() {",
          "    let _ = collective_object::bytes();",
          "    let _ = collective_http::edge_map();",
          "    #[cfg(feature = \"extra\")]",
          "    let _ = extra_helper();",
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

      // Edge Clippy must still lint unrelated optional features (`extra`) even when
      // collective-cli also has direct and transitive optional heavy dependencies.
      const cliMainPath = path.join(cli.dir, "src", "main.rs");
      const origCliMain = fs.readFileSync(cliMainPath, "utf8");
      writeFile(
        cliMainPath,
        [
          "#[cfg(feature = \"extra\")]",
          "fn extra_helper(x: u32) -> bool {",
          "    x == x",
          "}",
          "",
          "fn main() {",
          "    let _ = collective_object::bytes();",
          "    let _ = collective_http::edge_map();",
          "    #[cfg(feature = \"extra\")]",
          "    let _ = extra_helper(1);",
          "}",
          "",
        ].join("\n")
      );
      const extraFeatureClippyFail = runToolsCheck();
      assert.notEqual(
        extraFeatureClippyFail.status,
        0,
        "expected edge Clippy to catch clippy::eq_op inside optional feature `extra`"
      );
      assert.match(
        `${extraFeatureClippyFail.stdout}\n${extraFeatureClippyFail.stderr}`,
        /clippy::eq_op|equal expressions/
      );
      writeFile(cliMainPath, origCliMain);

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

      // Omitting #![no_std] (or hiding it inside stringify!) while calling a std API
      // outside Clippy's denylist must fail tools/check.
      const objLibPath = path.join(obj.dir, "src", "lib.rs");
      const origObjLib = fs.readFileSync(objLibPath, "utf8");
      writeFile(
        objLibPath,
        [
          "pub const NOTE: &str = stringify!(#![no_std]);",
          "",
          "pub fn bytes() -> Vec<u8> {",
          '    std::fs::read("missing").unwrap_or_default()',
          "}",
          "",
        ].join("\n")
      );
      const omittedNoStdFail = runToolsCheck();
      assert.notEqual(
        omittedNoStdFail.status,
        0,
        "expected tools/check to reject runtime = \"no_std\" crate hiding #![no_std] in stringify!"
      );
      assert.match(
        `${omittedNoStdFail.stdout}\n${omittedNoStdFail.stderr}`,
        /must unconditionally declare #!\[no_std\]/
      );

      // #![no_std] compilation check must also reject std usage when #![no_std] is declared.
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
      writeFile(objLibPath, origObjLib);
    });
  });

  it("fails tools/check when a populated workspace retains empty default-members = []", () => {
    withTempWorkspace(({ wsDir, addCrate, writeRootCargo, generateLockfile }) => {
      installToolsCheck(wsDir);

      const rt = addCrate("collective-runtime", {
        kind: "kit",
        runtime: "deterministic",
        libRs: [
          "pub fn ok() -> u32 {",
          "    1",
          "}",
          "",
          "#[cfg(test)]",
          "mod tests {",
          "    #[test]",
          "    fn failing_unit_test() {",
          "        assert_eq!(1, 2);",
          "    }",
          "}",
          "",
        ].join("\n"),
      });

      // Mirror current root Cargo.toml where default-members = [] is left empty
      // while a non-isolated workspace member is added.
      writeRootCargo({
        members: ["crates/collective-runtime"],
        defaultMembers: [],
      });
      generateLockfile();

      const runToolsCheck = () =>
        spawnSync(path.join(wsDir, "tools", "check"), [], {
          cwd: wsDir,
          encoding: "utf8",
        });

      const emptyDefaultFail = runToolsCheck();
      assert.notEqual(
        emptyDefaultFail.status,
        0,
        "expected tools/check to fail when non-isolated members are omitted from default-members"
      );
      assert.match(
        `${emptyDefaultFail.stdout}\n${emptyDefaultFail.stderr}`,
        /collective-runtime.*must be included in workspace\.default-members/
      );

      // Once added to default-members, tools/check runs cargo test and catches the failing test.
      writeRootCargo({
        members: ["crates/collective-runtime"],
        defaultMembers: ["crates/collective-runtime"],
      });
      const testFail = runToolsCheck();
      assert.notEqual(
        testFail.status,
        0,
        "expected tools/check to fail on failing Rust unit test once default-members is populated"
      );
      assert.match(
        `${testFail.stdout}\n${testFail.stderr}`,
        /failing_unit_test/
      );

      // Fixing the unit test makes tools/check pass cleanly.
      writeFile(
        path.join(rt.dir, "src", "lib.rs"),
        [
          "pub fn ok() -> u32 {",
          "    1",
          "}",
          "",
          "#[cfg(test)]",
          "mod tests {",
          "    #[test]",
          "    fn passing_unit_test() {",
          "        assert_eq!(super::ok(), 1);",
          "    }",
          "}",
          "",
        ].join("\n")
      );
      const passRes = runToolsCheck();
      assert.equal(
        passRes.status,
        0,
        `expected tools/check to pass after fixing default-members and unit test:\nSTDOUT:\n${passRes.stdout}\nSTDERR:\n${passRes.stderr}`
      );
    });
  });

  it("isolates per-package edge Clippy passes when two io crates jointly unify a heavy dependency while retaining optional-feature lint coverage", () => {
    withTempWorkspace(({ wsDir, addExternalCrate, addCrate, writeRootCargo, generateLockfile }) => {
      installToolsCheck(wsDir);

      // Two io crates depend on shared-helper with individually safe optional features:
      // one activates `backend` and the other forwards `backend?/tor`. Together in one
      // Cargo invocation they would unify features and compile arti-client's compile_error!.
      const artiDir = addExternalCrate("arti-client", {
        libRs: 'compile_error!("cross-package feature unification must not build heavy dependency");\n',
      });
      const backendDir = addExternalCrate("backend", {
        dependencies: {
          "arti-client": `{ path = ${JSON.stringify(artiDir)}, optional = true }`,
        },
        features: {
          default: [],
          tor: ["dep:arti-client"],
        },
      });
      const sharedHelperDir = addExternalCrate("shared-helper", {
        dependencies: {
          backend: `{ path = ${JSON.stringify(backendDir)}, optional = true }`,
        },
        features: {
          default: [],
          "with-backend": ["dep:backend"],
          "with-tor-if-backend": ["backend?/tor"],
        },
      });

      const http = addCrate("collective-http", {
        kind: "implementation",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          `shared-helper = { path = ${JSON.stringify(sharedHelperDir)} }`,
          "",
          "[features]",
          "default = []",
          'opt-backend = ["shared-helper/with-backend"]',
        ].join("\n"),
        libRs: [
          "pub fn marker() {",
          "    shared_helper::marker();",
          "}",
          "",
          '#[cfg(feature = "opt-backend")]',
          "pub fn backend_helper() -> bool {",
          "    true",
          "}",
          "",
        ].join("\n"),
      });

      const storageFs = addCrate("collective-storage-fs", {
        kind: "implementation",
        runtime: "io",
        extraToml: [
          "[dependencies]",
          `shared-helper = { path = ${JSON.stringify(sharedHelperDir)} }`,
          "",
          "[features]",
          "default = []",
          'opt-weak-tor = ["shared-helper/with-tor-if-backend"]',
        ].join("\n"),
        libRs: [
          "pub fn marker() {",
          "    shared_helper::marker();",
          "}",
          "",
          '#[cfg(feature = "opt-weak-tor")]',
          "pub fn tor_hook_helper() -> bool {",
          "    true",
          "}",
          "",
        ].join("\n"),
      });

      const members = [
        "crates/collective-http",
        "crates/collective-storage-fs",
      ];
      writeRootCargo({ members, defaultMembers: members });
      generateLockfile();

      // Prove that combining both io packages in one --all-features Cargo invocation
      // genuinely unifies features and triggers arti-client's compile_error!.
      const combinedRes = spawnSync(
        "cargo",
        [
          "check",
          "--locked",
          "--all-features",
          "-p",
          "collective-http",
          "-p",
          "collective-storage-fs",
        ],
        { cwd: wsDir, encoding: "utf8" }
      );
      assert.notEqual(
        combinedRes.status,
        0,
        "expected combined --all-features Cargo invocation to trigger compile_error! via feature unification"
      );
      assert.match(
        `${combinedRes.stdout}\n${combinedRes.stderr}`,
        /cross-package feature unification must not build heavy dependency/
      );

      const runToolsCheck = () =>
        spawnSync(path.join(wsDir, "tools", "check"), [], {
          cwd: wsDir,
          encoding: "utf8",
        });

      const passRes = runToolsCheck();
      assert.equal(
        passRes.status,
        0,
        `expected tools/check to pass without unifying features across io crates:\nSTDOUT:\n${passRes.stdout}\nSTDERR:\n${passRes.stderr}`
      );

      // Retain optional-feature Clippy coverage on both io crates.
      const httpLibPath = path.join(http.dir, "src", "lib.rs");
      const origHttpLib = fs.readFileSync(httpLibPath, "utf8");
      writeFile(
        httpLibPath,
        [
          "pub fn marker() {",
          "    shared_helper::marker();",
          "}",
          "",
          '#[cfg(feature = "opt-backend")]',
          "pub fn backend_helper(x: u32) -> bool {",
          "    x == x",
          "}",
          "",
        ].join("\n")
      );
      const httpLintFail = runToolsCheck();
      assert.notEqual(
        httpLintFail.status,
        0,
        "expected edge Clippy to catch clippy::eq_op inside collective-http optional feature"
      );
      assert.match(
        `${httpLintFail.stdout}\n${httpLintFail.stderr}`,
        /clippy::eq_op|equal expressions/
      );
      writeFile(httpLibPath, origHttpLib);

      const fsLibPath = path.join(storageFs.dir, "src", "lib.rs");
      const origFsLib = fs.readFileSync(fsLibPath, "utf8");
      writeFile(
        fsLibPath,
        [
          "pub fn marker() {",
          "    shared_helper::marker();",
          "}",
          "",
          '#[cfg(feature = "opt-weak-tor")]',
          "pub fn tor_hook_helper(x: u32) -> bool {",
          "    x == x",
          "}",
          "",
        ].join("\n")
      );
      const fsLintFail = runToolsCheck();
      assert.notEqual(
        fsLintFail.status,
        0,
        "expected edge Clippy to catch clippy::eq_op inside collective-storage-fs optional feature"
      );
      assert.match(
        `${fsLintFail.stdout}\n${fsLintFail.stderr}`,
        /clippy::eq_op|equal expressions/
      );
      writeFile(fsLibPath, origFsLib);
    });
  });
});
