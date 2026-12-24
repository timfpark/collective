"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { describe, it } = require("node:test");

const REPO_ROOT = path.resolve(__dirname, "..", "..");
const LINK_CHECKER_BIN = path.join(REPO_ROOT, "tools", "check-markdown-links");
const WORKSPACE_CHECKER_BIN = path.join(
  REPO_ROOT,
  "tools",
  "check-workspace-deps"
);
const CHECK_SCRIPT = path.join(REPO_ROOT, "tools", "check");

function writeFile(filePath, content) {
  fs.mkdirSync(path.dirname(filePath), { recursive: true });
  fs.writeFileSync(filePath, content, "utf8");
}

function withTempRepo(fn) {
  const tmpRoot = fs.mkdtempSync(
    path.join(os.tmpdir(), "collective-md-links-test-")
  );
  const repoDir = path.join(tmpRoot, "repo");
  fs.mkdirSync(repoDir, { recursive: true });

  function runChecker(args = ["--root", repoDir], opts = {}) {
    return spawnSync(LINK_CHECKER_BIN, args, {
      encoding: "utf8",
      ...opts,
    });
  }

  try {
    fn({ tmpRoot, repoDir, runChecker });
  } finally {
    fs.rmSync(tmpRoot, { recursive: true, force: true });
  }
}

function assertPasses(res, context = "") {
  assert.equal(
    res.status,
    0,
    `expected check-markdown-links to pass${context ? ` (${context})` : ""}, got status ${res.status}:\nSTDOUT:\n${res.stdout}\nSTDERR:\n${res.stderr}`
  );
}

function assertFailsWith(res, pattern, context = "") {
  assert.notEqual(
    res.status,
    0,
    `expected check-markdown-links to fail${context ? ` (${context})` : ""}, but it passed:\nSTDOUT:\n${res.stdout}\nSTDERR:\n${res.stderr}`
  );
  const combined = `${res.stdout}\n${res.stderr}`;
  assert.match(
    combined,
    pattern,
    `expected diagnostic matching ${pattern}${context ? ` (${context})` : ""}, got:\n${combined}`
  );
}

describe("tools/check-markdown-links", () => {
  it("passes on valid relative file and directory links, fragments, queries, angle brackets, and reference definitions", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(path.join(repoDir, "assets", "icon.txt"), "icon\n");
      writeFile(path.join(repoDir, "docs", "guide.md"), "# Guide\n\n[Back](../README.md)\n");
      writeFile(path.join(repoDir, "docs", "my guide.md"), "# Spaced Guide\n");
      writeFile(path.join(repoDir, "docs", "spec(v1).md"), "# Spec\n");
      writeFile(
        path.join(repoDir, "docs", "notes.markdown"),
        "# Notes\n\nSee [guide](./guide.md#details) and [parent](..).\n"
      );
      writeFile(
        path.join(repoDir, "README.md"),
        [
          "# Repo 🚀",
          "",
          "- Inline file: [guide](./docs/guide.md)",
          "- Directory with slash: [docs](./docs/)",
          "- Directory without slash: [docs2](docs)",
          "- Fragment stripped: [section](./docs/guide.md#overview)",
          "- Query and fragment stripped: [query](./docs/guide.md?raw=1#overview)",
          "- Angle brackets with spaces: [spaced](<./docs/my guide.md#part-1>)",
          "- Percent-encoded spaces: [encoded](./docs/my%20guide.md)",
          "- Balanced parentheses: [spec](./docs/spec(v1).md)",
          '- Inline with title: [titled](./docs/guide.md "Guide Title")',
          "- Nested image in link: [![icon](./assets/icon.txt)](./docs/guide.md)",
          "- Code in label: [`./docs/guide.md`](./docs/guide.md)",
          "- Multi-line label: [line one",
          "  line two](./docs/notes.markdown)",
          "- Reference links: [r1], [r2], [r3]",
          "",
          "[r1]: ./docs/guide.md",
          '[r2]: <./docs/my guide.md#top> "Spaced Title"',
          "[r3]:",
          "  ./docs/spec(v1).md?view=1#v1",
          "",
        ].join("\n")
      );

      assertPasses(runChecker(), "valid links with --root");
      assertPasses(runChecker([], { cwd: repoDir }), "valid links with cwd");
    });
  });

  it("ignores fenced code blocks, inline code spans, escaped links, external URLs, same-file anchors, and footnotes", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(path.join(repoDir, "real.md"), "# Real\n");
      writeFile(
        path.join(repoDir, "README.md"),
        [
          "# Exclusions",
          "",
          "```markdown",
          "[broken in backtick fence](./missing-1.md)",
          "[ref-in-fence]: ./missing-2.md",
          "```",
          "",
          "~~~md",
          "[broken in tilde fence](./missing-3.md)",
          "~~~",
          "",
          "````markdown",
          "```",
          "[broken in 4-tick fence](./missing-4.md)",
          "```",
          "````",
          "",
          "- List item with indented fence:",
          "",
          "  ```sh",
          '  echo "[broken in indented fence](./missing-5.md)"',
          "  ```",
          "",
          "Inline code: `[broken](./missing-6.md)` and `` `[broken2](./missing-7.md)` ``.",
          "",
          "Multi-line `inline code",
          "[ref-in-inline-code]: ./missing-8.md",
          "still code` then [valid](./real.md).",
          "",
          "Escaped: \\[not a link](./missing-9.md).",
          "",
          "External URLs: [http](http://example.com/a), [https](https://example.com/b#x),",
          "[mail](mailto:user@example.com), [proto](//example.com/c),",
          "[collective](collective://public/abc123?net=tor).",
          "",
          "Same-file anchors: [top](#exclusions), [empty](#), [query-only](?tab=1).",
          "",
          "Footnote usage[^1].",
          "",
          "[^1]: Footnote prose that must not be treated as a relative file link.",
          "",
          "[ext-ref]: https://example.com/docs",
          "[anchor-ref]: #exclusions",
          "",
        ].join("\n")
      );

      assertPasses(runChecker(), "excluded constructs");
    });
  });

  it("respects root and nested .gitignore rules and skips .git/, target/, and node_modules/", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(
        path.join(repoDir, ".gitignore"),
        [
          "# comment",
          "ignored-dir/",
          "*.draft.md",
          "!keep.draft.md",
          "",
        ].join("\n")
      );
      writeFile(path.join(repoDir, "docs", ".gitignore"), "generated/\n");

      // Broken links in skipped/ignored locations must not fail.
      writeFile(path.join(repoDir, ".git", "notes.md"), "[bad](./nope.md)\n");
      writeFile(path.join(repoDir, "target", "doc.md"), "[bad](./nope.md)\n");
      writeFile(
        path.join(repoDir, "node_modules", "pkg", "README.md"),
        "[bad](./nope.md)\n"
      );
      writeFile(
        path.join(repoDir, "ignored-dir", "bad.md"),
        "[bad](./nope.md)\n"
      );
      writeFile(path.join(repoDir, "skip.draft.md"), "[bad](./nope.md)\n");
      writeFile(
        path.join(repoDir, "docs", "generated", "auto.md"),
        "[bad](./nope.md)\n"
      );
      writeFile(path.join(repoDir, "README.md"), "# Clean\n");

      assertPasses(runChecker(), "ignored and skipped directories");

      // Negated pattern `!keep.draft.md` must still be checked.
      writeFile(
        path.join(repoDir, "keep.draft.md"),
        "# Draft\n\n[broken](./missing-from-unignored.md)\n"
      );
      const res = runChecker();
      assertFailsWith(
        res,
        /keep\.draft\.md:3: broken link '\.\/missing-from-unignored\.md'/,
        "negated gitignore file"
      );
    });
  });

  it("rejects relative, absolute, and symlink targets that escape the repository root", () => {
    withTempRepo(({ tmpRoot, repoDir, runChecker }) => {
      const outsideFile = path.join(tmpRoot, "outside.md");
      writeFile(outsideFile, "# Outside the repo\n");

      const symlinkPath = path.join(repoDir, "docs", "escape-link.md");
      fs.mkdirSync(path.dirname(symlinkPath), { recursive: true });
      fs.symlinkSync(outsideFile, symlinkPath);

      writeFile(
        path.join(repoDir, "docs", "escapes.md"),
        [
          "# Escapes",
          "",
          "[relative escape](../../outside.md)",
          `[absolute escape](${outsideFile})`,
          "[symlink escape](./escape-link.md)",
          "",
        ].join("\n")
      );

      const res = runChecker();
      assertFailsWith(
        res,
        /docs\/escapes\.md:3: broken link '\.\.\/\.\.\/outside\.md'.*escapes repository root/,
        "relative escape"
      );
      assertFailsWith(
        res,
        /docs\/escapes\.md:4: broken link '.*outside\.md'.*escapes repository root/,
        "absolute escape"
      );
      assertFailsWith(
        res,
        /docs\/escapes\.md:5: broken link '\.\/escape-link\.md'.*escapes repository root/,
        "symlink escape"
      );
    });
  });

  it("reports broken inline and reference links with exact file paths and 1-based line numbers", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(path.join(repoDir, "README.md"), "# Root\n");
      writeFile(
        path.join(repoDir, "docs", "broken.md"),
        [
          "# Broken links",
          "",
          "See [missing](./no-such-file.md#section).",
          "",
          "Also [missing space](<./no such file.md>).",
          "",
          "[broken-ref]: ../missing-root.md",
          "",
          "🚀 Prefix emoji before [valid](../README.md) and",
          "[after-emoji](./missing-after-emoji.md?raw=1).",
          "",
        ].join("\n")
      );

      const res = runChecker();
      assertFailsWith(
        res,
        /docs\/broken\.md:3: broken link '\.\/no-such-file\.md#section'/,
        "inline link line 3"
      );
      assertFailsWith(
        res,
        /docs\/broken\.md:5: broken link '\.\/no such file\.md'/,
        "angle-bracket link line 5"
      );
      assertFailsWith(
        res,
        /docs\/broken\.md:7: broken link '\.\.\/missing-root\.md'/,
        "reference link line 7"
      );
      assertFailsWith(
        res,
        /docs\/broken\.md:10: broken link '\.\/missing-after-emoji\.md\?raw=1'/,
        "post-emoji link line 10"
      );
    });
  });

  it("is wired into tools/check and fails tools/check on a broken Markdown link", () => {
    withTempRepo(({ repoDir }) => {
      fs.copyFileSync(
        path.join(REPO_ROOT, ".markdownlint-cli2.jsonc"),
        path.join(repoDir, ".markdownlint-cli2.jsonc")
      );
      fs.mkdirSync(path.join(repoDir, "tools"), { recursive: true });
      fs.copyFileSync(CHECK_SCRIPT, path.join(repoDir, "tools", "check"));
      fs.chmodSync(path.join(repoDir, "tools", "check"), 0o755);
      fs.copyFileSync(
        LINK_CHECKER_BIN,
        path.join(repoDir, "tools", "check-markdown-links")
      );
      fs.chmodSync(path.join(repoDir, "tools", "check-markdown-links"), 0o755);
      fs.copyFileSync(
        WORKSPACE_CHECKER_BIN,
        path.join(repoDir, "tools", "check-workspace-deps")
      );
      fs.chmodSync(path.join(repoDir, "tools", "check-workspace-deps"), 0o755);

      writeFile(
        path.join(repoDir, "Cargo.toml"),
        '[workspace]\nmembers = []\ndefault-members = []\nresolver = "2"\n'
      );
      writeFile(
        path.join(repoDir, "README.md"),
        "# Test\n\nSee [broken](./missing.md).\n"
      );

      const failRes = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
      });
      assertFailsWith(
        failRes,
        /README\.md:3: broken link '\.\/missing\.md'/,
        "tools/check broken link"
      );

      writeFile(path.join(repoDir, "missing.md"), "# Now Exists\n");
      const passRes = spawnSync(path.join(repoDir, "tools", "check"), [], {
        cwd: repoDir,
        encoding: "utf8",
      });
      assertPasses(passRes, "tools/check after fixing link");
    });
  });
});
