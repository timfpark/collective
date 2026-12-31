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

  it("recognizes fenced code blocks opened directly after unordered and ordered list markers without masking subsequent links", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(
        path.join(repoDir, "docs", "list-fences.md"),
        [
          "# List-item fences",
          "",
          "- ```markdown",
          "  [ignored-dash](./missing-dash-fence.md)",
          "",
          "  [ignored-dash-after-blank](./missing-dash-blank.md)",
          "  ```",
          "- [real-after-dash](./missing-after-dash.md)",
          "",
          "* ~~~md",
          "  [ignored-star](./missing-star-fence.md)",
          "  ~~~",
          "* [real-after-star](./missing-after-star.md)",
          "",
          "+ ````markdown",
          "  ```",
          "  [ignored-plus](./missing-plus-fence.md)",
          "  ```",
          "  ````",
          "+ [real-after-plus](./missing-after-plus.md)",
          "",
          "1. ```markdown",
          "   [ignored-ordered-dot](./missing-ordered-dot.md)",
          "   ```",
          "2. [real-after-ordered-dot](./missing-after-ordered-dot.md)",
          "",
          "10) ~~~markdown",
          "    [ignored-ordered-paren](./missing-ordered-paren.md)",
          "    ~~~",
          "11) [real-after-ordered-paren](./missing-after-ordered-paren.md)",
          "",
          "> - ```markdown",
          ">   [ignored-quoted-list](./missing-quoted-list.md)",
          ">   ```",
          "> [real-after-quoted-list](./missing-after-quoted-list.md)",
          "",
          "- ```markdown",
          "  [ignored-unclosed-list-fence](./missing-unclosed-list.md)",
          "- [real-after-unclosed-list-fence](./missing-after-unclosed-list.md)",
          "",
          "> 10. Example",
          ">",
          ">     ~~~markdown",
          ">     [ignored-quoted-ordered-continuation](./missing-quoted-ordered-cont.md)",
          ">     ~~~",
          ">",
          "> [real-after-quoted-ordered-continuation](./missing-after-quoted-ordered-cont.md)",
          "",
          "> 10. Nested list with extra fence indent",
          ">     - Inner item",
          ">",
          ">          ~~~md",
          ">          [ignored-quoted-nested-cont](./missing-quoted-nested-cont.md)",
          ">          ~~~",
          ">",
          "> [real-after-quoted-nested-cont](./missing-after-quoted-nested-cont.md)",
          "",
          "1. First item",
          "2. ~~~markdown",
          "   [ignored-sibling-ordered](./missing-sibling-ordered.md)",
          "   ~~~",
          "   [real-after-sibling-ordered](./missing-after-sibling-ordered.md)",
          "",
          "> 10. Quoted first item",
          "> 11. ~~~markdown",
          ">     [ignored-quoted-sibling-ordered](./missing-quoted-sibling-ordered.md)",
          ">     ~~~",
          ">     [real-after-quoted-sibling-ordered](./missing-after-quoted-sibling-ordered.md)",
          "",
          "- Outer item",
          "  1. Nested first item",
          "  2. ```markdown",
          "     [ignored-nested-sibling-ordered](./missing-nested-sibling-ordered.md)",
          "     ```",
          "     [real-after-nested-sibling-ordered](./missing-after-nested-sibling-ordered.md)",
          "",
          "Ordinary paragraph",
          "2. ~~~markdown",
          "   [real-paragraph-non-list](./missing-paragraph-non-list.md)",
          "",
        ].join("\n")
      );

      const res = runChecker();
      assert.notEqual(res.status, 0);
      const combined = `${res.stdout}\n${res.stderr}`;

      // Every broken example inside a list-item fence must be ignored.
      for (const ignored of [
        "missing-dash-fence.md",
        "missing-dash-blank.md",
        "missing-star-fence.md",
        "missing-plus-fence.md",
        "missing-ordered-dot.md",
        "missing-ordered-paren.md",
        "missing-quoted-list.md",
        "missing-unclosed-list.md",
        "missing-quoted-ordered-cont.md",
        "missing-quoted-nested-cont.md",
        "missing-sibling-ordered.md",
        "missing-quoted-sibling-ordered.md",
        "missing-nested-sibling-ordered.md",
      ]) {
        assert.doesNotMatch(
          combined,
          new RegExp(ignored.replace(/\./g, "\\.")),
          `expected ${ignored} inside list-item fence to be ignored`
        );
      }

      // Every real broken link after each fence must be reported at its exact original line.
      assertFailsWith(
        res,
        /docs\/list-fences\.md:8: broken link '\.\/missing-after-dash\.md'/,
        "link after dash list fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:13: broken link '\.\/missing-after-star\.md'/,
        "link after star list fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:20: broken link '\.\/missing-after-plus\.md'/,
        "link after plus list fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:25: broken link '\.\/missing-after-ordered-dot\.md'/,
        "link after ordered-dot list fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:30: broken link '\.\/missing-after-ordered-paren\.md'/,
        "link after ordered-paren list fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:35: broken link '\.\/missing-after-quoted-list\.md'/,
        "link after quoted list fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:39: broken link '\.\/missing-after-unclosed-list\.md'/,
        "link after unclosed list fence exiting container"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:47: broken link '\.\/missing-after-quoted-ordered-cont\.md'/,
        "link after quoted ordered-list continuation tilde fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:56: broken link '\.\/missing-after-quoted-nested-cont\.md'/,
        "link after quoted nested list continuation tilde fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:62: broken link '\.\/missing-after-sibling-ordered\.md'/,
        "link after consecutive numbered sibling item tilde fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:68: broken link '\.\/missing-after-quoted-sibling-ordered\.md'/,
        "link after quoted consecutive numbered sibling item tilde fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:75: broken link '\.\/missing-after-nested-sibling-ordered\.md'/,
        "link after nested consecutive numbered sibling item fence"
      );
      assertFailsWith(
        res,
        /docs\/list-fences\.md:79: broken link '\.\/missing-paragraph-non-list\.md'/,
        "link after non-1 ordered marker interrupting ordinary paragraph"
      );
      assert.match(combined, /13 broken links/);
    });
  });

  it("ignores links inside HTML comments while preserving line numbers and code-context precedence", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(
        path.join(repoDir, "docs", "comments.md"),
        [
          "# HTML comments",
          "",
          "<!-- [ignored-single](./missing-single-comment.md) -->",
          "<!--",
          "[ignored-multiline](./missing-multiline-comment.md)",
          "",
          "[ignored-ref]: ./missing-ref-comment.md",
          "```markdown",
          "unclosed fence inside comment must not mask subsequent links",
          "-->",
          "[real-after-comments](./missing-after-comments.md)",
          "",
          "Inline `<!--` must not open a comment before [real-after-inline-code](./missing-after-inline-code.md) and `-->`.",
          "",
          "```html",
          "<!-- unclosed comment inside fenced code block",
          "```",
          "[real-after-fenced-comment](./missing-after-fenced-comment.md)",
          "",
          "\\<!-- escaped opener leaves [real-after-escape](./missing-after-escape.md) active -->",
          "",
          "<!-- comment with stray `backtick [ignored-backtick](./missing-backtick-comment.md) -->",
          "[real-after-backtick-comment](./missing-after-backtick-comment.md)",
          "",
          "<!--> [real-after-short-comment](./missing-after-short-comment.md)",
          "",
          "   <!--",
          "[ignored-three-space-comment](./missing-three-space-comment.md)",
          "-->",
          "[real-after-three-space-comment](./missing-after-three-space-comment.md)",
          "",
          "> 10. Quoted list comment",
          ">",
          ">     <!--",
          ">     [ignored-quoted-list-comment](./missing-quoted-list-comment.md)",
          ">     -->",
          ">",
          "> [real-after-quoted-list-comment](./missing-after-quoted-list-comment.md)",
          "",
        ].join("\n")
      );

      const res = runChecker();
      assert.notEqual(res.status, 0);
      const combined = `${res.stdout}\n${res.stderr}`;

      for (const ignored of [
        "missing-single-comment.md",
        "missing-multiline-comment.md",
        "missing-ref-comment.md",
        "missing-backtick-comment.md",
        "missing-three-space-comment.md",
        "missing-quoted-list-comment.md",
      ]) {
        assert.doesNotMatch(
          combined,
          new RegExp(ignored.replace(/\./g, "\\.")),
          `expected ${ignored} inside HTML comment to be ignored`
        );
      }

      assertFailsWith(
        res,
        /docs\/comments\.md:11: broken link '\.\/missing-after-comments\.md'/,
        "link after multiline comment with unclosed fence"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:13: broken link '\.\/missing-after-inline-code\.md'/,
        "link after inline code containing <!--"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:18: broken link '\.\/missing-after-fenced-comment\.md'/,
        "link after fenced code block containing <!--"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:20: broken link '\.\/missing-after-escape\.md'/,
        "link after escaped \\<!--"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:23: broken link '\.\/missing-after-backtick-comment\.md'/,
        "link after comment containing stray backtick"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:25: broken link '\.\/missing-after-short-comment\.md'/,
        "link after self-closing <!-->"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:30: broken link '\.\/missing-after-three-space-comment\.md'/,
        "link after 3-space indented HTML comment"
      );
      assertFailsWith(
        res,
        /docs\/comments\.md:38: broken link '\.\/missing-after-quoted-list-comment\.md'/,
        "link after quoted ordered-list continuation HTML comment"
      );
      assert.match(combined, /8 broken links/);
    });
  });

  it("distinguishes indented code containing literal comment or fence openers from real blocks", () => {
    withTempRepo(({ repoDir, runChecker }) => {
      writeFile(path.join(repoDir, "docs", "real.md"), "# Real\n");
      writeFile(
        path.join(repoDir, "docs", "indented-code.md"),
        [
          "# Example",
          "",
          "    <!--",
          "",
          "[real-after-top-level-indented-comment](./missing-after-top-level.md)",
          "",
          "    <!--",
          "[real-before-later-close](./missing-before-later-close.md)",
          "-->",
          "",
          "    ```markdown",
          "    [ignored-in-indented-code](./missing-in-indented-code.md)",
          "",
          "[real-after-indented-fence](./missing-after-indented-fence.md)",
          "",
          "> # Quoted example",
          ">",
          ">     <!--",
          ">",
          "> [real-after-quoted-indented-comment](./missing-after-quoted-indented.md)",
          "",
          "- List example",
          "",
          "      <!--",
          "      [ignored-in-list-indented-code](./missing-in-list-indented.md)",
          "",
          "  [real-after-list-indented-comment](./missing-after-list-indented.md)",
          "",
          "Paragraph continuation",
          "    <!--",
          "",
          "[real-after-paragraph-indented-comment](./missing-after-paragraph-indented.md)",
          "",
          "[valid-ref]: ./real.md",
          "    <!--",
          "[real-after-ref-indented-comment](./missing-after-ref-indented.md)",
          "-->",
          "",
          "[indented-ref]:",
          "    ./missing-indented-ref-dest.md",
          "",
          "[indented-angle-ref]:",
          "    <./missing-indented-angle-ref-dest.md>",
          "",
          "[pending-comment-ref]:",
          "<!--",
          "",
          "[ignored-pending-ref-comment](./missing-pending-ref-comment.md)",
          "-->",
          "[real-after-pending-ref-comment](./missing-after-pending-ref-comment.md)",
          "",
          "[pending-fence-ref]:",
          "```markdown",
          "[ignored-pending-ref-fence](./missing-pending-ref-fence.md)",
          "```",
          "[real-after-pending-ref-fence](./missing-after-pending-ref-fence.md)",
          "",
          "[pending-indented-comment-ref]:",
          "    <!--",
          "",
          "[real-after-pending-ref-indented-comment](./missing-after-pending-ref-indented-comment.md)",
          "",
        ].join("\n")
      );

      const res = runChecker();
      assert.notEqual(res.status, 0);
      const combined = `${res.stdout}\n${res.stderr}`;

      for (const ignored of [
        "missing-in-indented-code.md",
        "missing-in-list-indented.md",
        "missing-pending-ref-comment.md",
        "missing-pending-ref-fence.md",
      ]) {
        assert.doesNotMatch(
          combined,
          new RegExp(ignored.replace(/\./g, "\\.")),
          `expected ${ignored} inside ignored block to be skipped`
        );
      }

      assertFailsWith(
        res,
        /docs\/indented-code\.md:5: broken link '\.\/missing-after-top-level\.md'/,
        "visible link after top-level 4-space indented <!--"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:8: broken link '\.\/missing-before-later-close\.md'/,
        "visible link between 4-space indented <!-- and later -->"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:14: broken link '\.\/missing-after-indented-fence\.md'/,
        "visible link after top-level 4-space indented ```"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:20: broken link '\.\/missing-after-quoted-indented\.md'/,
        "visible link after blockquote 4-space indented <!--"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:27: broken link '\.\/missing-after-list-indented\.md'/,
        "visible link after list-item indented code <!--"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:32: broken link '\.\/missing-after-paragraph-indented\.md'/,
        "visible link after paragraph-indented literal <!--"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:36: broken link '\.\/missing-after-ref-indented\.md'/,
        "visible link after single-line ref def followed by 4-space indented <!--"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:40: broken link '\.\/missing-indented-ref-dest\.md'/,
        "4-space indented destination on next line of reference definition"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:43: broken link '\.\/missing-indented-angle-ref-dest\.md'/,
        "4-space indented angle-bracket destination on next line of reference definition"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:50: broken link '\.\/missing-after-pending-ref-comment\.md'/,
        "visible link after pending ref label followed by multiline HTML comment with blank line"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:56: broken link '\.\/missing-after-pending-ref-fence\.md'/,
        "visible link after pending ref label followed by fenced code block"
      );
      assertFailsWith(
        res,
        /docs\/indented-code\.md:61: broken link '\.\/missing-after-pending-ref-indented-comment\.md'/,
        "visible link after pending ref label followed by 4-space indented literal <!--"
      );
      assert.match(combined, /12 broken links/);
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
        path.join(REPO_ROOT, "tools", "check-doc-indexes"),
        path.join(repoDir, "tools", "check-doc-indexes")
      );
      fs.chmodSync(path.join(repoDir, "tools", "check-doc-indexes"), 0o755);
      writeFile(path.join(repoDir, "docs/adrs/README.md"), "# Decisions\n");
      writeFile(path.join(repoDir, "scorecard/records/README.md"), "# Experiments\n");
      fs.copyFileSync(
        WORKSPACE_CHECKER_BIN,
        path.join(repoDir, "tools", "check-workspace-deps")
      );
      fs.chmodSync(path.join(repoDir, "tools", "check-workspace-deps"), 0o755);

      writeFile(
        path.join(repoDir, "Cargo.toml"),
        '[workspace]\nmembers = []\ndefault-members = []\nresolver = "2"\n'
      );
      writeFile(path.join(repoDir, "crates", "README.md"), "# Workspace crates\n");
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
