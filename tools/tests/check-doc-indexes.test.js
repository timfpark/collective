"use strict";

const assert = require("node:assert/strict");
const { spawnSync } = require("node:child_process");
const fs = require("node:fs");
const os = require("node:os");
const path = require("node:path");
const { test } = require("node:test");

const checker = path.resolve(__dirname, "../check-doc-indexes");
const first = "[ADR 0001](./0001-first.md)";
const second = "[ADR 0002](./0002-second.md)";
const third = "[ADR 0003](./0003-third.md)";
const table = `## Records

| ADR | Title | Subsystems | Summary | Status |
| --- | --- | --- | --- | --- |
| [0001](./0001-first.md) | First | Tooling, Docs | Original. | Accepted |
| [0002](./0002-second.md) | Second | Tooling, Docs | Update. | Accepted |
`;

function adr(status = "", body = "") {
  return `---
subsystems:
  - Tooling
  - Docs
---

## Decision summary

Status: Accepted${status}

${body}
`;
}

function check(t, changes, expectedStatus) {
  const root = fs.mkdtempSync(path.join(os.tmpdir(), "collective-indexes-"));
  t.after(() => fs.rmSync(root, { recursive: true, force: true }));
  const files = {
    "docs/adrs/README.md": table,
    "docs/adrs/0001-first.md": adr(),
    "docs/adrs/0002-second.md": adr(),
    "scorecard/records/README.md": "# Results\n",
    ...changes,
  };
  for (const [name, text] of Object.entries(files)) {
    const file = path.join(root, name);
    fs.mkdirSync(path.dirname(file), { recursive: true });
    fs.writeFileSync(file, text);
  }
  const result = spawnSync(checker, ["--root", root], { encoding: "utf8" });
  assert.ifError(result.error);
  assert.equal(result.status, expectedStatus, result.stderr);
  return result.stderr;
}

test("pairs grouped, multiline amendments in both directions and cross-file findings", t => {
  check(t, {
    "docs/adrs/README.md": table +
      "| [0003](./0003-third.md) | Third | Tooling, Docs | Change (amends 0001, 0002). | Accepted |\n",
    "docs/adrs/0001-first.md": adr(`; amended 2026-12-31 by\n${second} and ${third}`),
    "docs/adrs/0002-second.md": adr(`; amends\n${first}; amended\n2026-12-31 by ${third}`),
    "docs/adrs/0003-third.md": adr(`; amends ${first}\nand ${second}`),
    "scorecard/records/a/README.md": "# A\n\n**Follow-up:**\n[B](../b/README.md) extends this.\n\n## Finding\n",
    "scorecard/records/b/README.md": "# B\n\n**Earlier result:** See [A](../a/README.md#finding).\n",
  }, 0);
});

test("a citation or commented-out row cannot index an ADR", t => {
  const errors = check(t, {
    "docs/adrs/README.md": `${table}\nSee ${third}.\n\n<!-- | ${third} | Third | Tooling, Docs | Change. | Accepted | -->`,
    "docs/adrs/0003-third.md": adr(),
  }, 1);
  assert.match(errors, /docs\/adrs\/README\.md: missing index row for docs\/adrs\/0003-third\.md/);
});

test("identifies duplicate rows, swapped targets and stale subsystem lists", t => {
  const errors = check(t, {
    "docs/adrs/README.md": table + "| [0002](./0001-first.md) | Second | CI | Update. | Accepted |\n",
  }, 1);
  assert.match(errors, /duplicate index row.*0002-second\.md/);
  assert.match(errors, /ADR 0002 must link to .*0002-second\.md, not .*0001-first\.md/);
  assert.match(errors, /Subsystems.*0002-second\.md.*Tooling, Docs/);
});

test("a body link cannot replace the reverse amendment in Status", t => {
  const errors = check(t, {
    "docs/adrs/0001-first.md": adr("", `Amended by ${second}.`),
    "docs/adrs/0002-second.md": adr(`; amends\n${first}`),
  }, 1);
  assert.match(errors, /0002-second\.md.*amends.*0001-first\.md.*missing amended by/);
});

test("checks the other direction and the declared index amendment against Status", t => {
  const errors = check(t, {
    "docs/adrs/README.md": table.replace("Update.", "Update (amends 0001)."),
    "docs/adrs/0001-first.md": adr(`; amended 2026-12-31 by ${second}`),
  }, 1);
  assert.match(errors, /0001-first\.md.*amended by.*0002-second\.md.*missing amends/);
  assert.match(errors, /README\.md:\d+: "amends 0001".*0002-second\.md Status/);
});

test("an earlier result needs a forward pointer, not an ordinary link or a fenced example", t => {
  const errors = check(t, {
    "scorecard/records/old.md": "See [new](./new.md).\n\n```md\n**Follow-up:** [new](./new.md)\n```\n",
    "scorecard/records/new.md": "**Earlier result:** This extends [old](./old.md).\n",
  }, 1);
  assert.match(errors, /new\.md.*Earlier result:.*old\.md.*missing \*\*Follow-up:\*\*/);
});

test("checks the exact result sections in an indexed report outside scorecard", t => {
  const errors = check(t, {
    "scorecard/records/README.md": `| Question | Evidence and limits | Decision or next step |
| --- | --- | --- |
| Faster? | [Trial](../../docs/trial.md#results) | Undecided |
`,
    "docs/trial.md": `## Results

### Original: full trial

**Follow-up:** [Repeat](#repeat)

### Repeat

**Earlier result:** [Other](#other)

### Other
`,
  }, 1);
  assert.match(errors, /trial\.md#original-full-trial.*#repeat.*missing \*\*Earlier result:\*\*/);
  assert.match(errors, /trial\.md#repeat.*#other.*missing \*\*Follow-up:\*\*/);
});

test("ordinary citations, dates, numbering and the authoring instructions declare no follow-up", t => {
  check(t, {
    "docs/adrs/0002-second.md": adr("", `See ${first}.`),
    "scorecard/records/README.md": "Use **Follow-up:** and **Earlier result:** for related work.\n",
    "scorecard/records/01.md": "# 2026-01-01\n",
    "scorecard/records/02.md": "# 2026-02-01\n\nThis also cites [01](./01.md).\n",
  }, 0);
});
