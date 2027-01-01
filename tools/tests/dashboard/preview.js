"use strict";

const fs = require("node:fs");
const http = require("node:http");
const path = require("node:path");
const { record: build } = require("../../dx/benchmark");
const { sample, workloads } = require("../../dx/benchmark/build");
const { summarize } = require("../../dx/daily");
const { render } = require("../../dx/dashboard");

const templates = fs.readFileSync(path.join(__dirname, "../fixtures/daily/records.jsonl"), "utf8")
  .trim().split("\n").map((line) => JSON.parse(line));

function fixture(kind = "history") {
  const start = { history: "2026-09-23", single: "2026-12-31", empty: "2026-12-25" }[kind];
  const end = "2027-01-01";
  const records = [];
  const gaps = [];
  for (let i = 0; i < 100 && kind !== "empty"; i++) {
    const day = new Date(Date.UTC(2026, 8, 23 + i)).toISOString().slice(0, 10);
    if (day < start) continue;
    const base = 10000 + i * 10;
    const wave = (i * 7 % 13) * 100;
    function record(invocation, offset) {
      const template = templates.find((r) => r.invocation === invocation);
      const run = String(base + offset);
      return { ...structuredClone(template), run, job: `1${run}`, revision: run.padEnd(40, "a"),
        time: `${day}T0${offset}:00:00.000Z` };
    }

    for (const n of [1, 2]) {
      const check = record("check", n);
      if (day >= "2026-12-28") {
        check.environment.runner = "ubuntu-24.04";
        check.recipe.version++;
      }
      const compilation = 3500 + wave;
      const execution = 7000 + wave + (n - 1) * 501 + (day === "2026-12-18" ? 9000 : 0);
      const total = execution + compilation + 400;
      check.samples = [sample("test.execution", "workspace", execution, "ms"),
        sample("test.build", "workspace", compilation, "ms"), sample("test.total", "workspace", total, "ms"),
        sample("check.total", "workspace", total + 16000, "ms")];
      records.push(check);
    }
    if (day === "2026-12-30") gaps.push({ day, source: "check", status: "partial", run: String(base + 5) });

    if (day === "2026-12-27") {
      gaps.push({ day, source: "build", status: "skipped", run: String(base + 3) });
    } else {
      const metadata = record("build.release-cli", 3);
      for (const [j, spec] of workloads({ features: {} }).entries()) {
        const ms = [40000, 67000, 1000, 1800, 2500][j] + wave * (spec.edit ? 1 : 5);
        records.push(build(metadata, spec, [sample(spec.metric, spec.scope, ms, "ms")]));
      }
    }

    if (day === "2026-12-29") continue;
    const coverage = record("coverage", 4);
    const counts = (scope, lines, regions, total) => [
      { ...sample("coverage.lines", scope, lines), total },
      { ...sample("coverage.regions", scope, regions), total: 2 * total },
      { metric: "coverage.changed_lines", scope, status: "missing", reason: "missing-merge-base" },
    ];
    coverage.samples = [
      ...counts("collective-cli", 600 + 2 * i, 1300 + i, 1000),
      ...counts("collective-fs", 900, 1650, 1000),
      ...counts("workspace", 1500 + 2 * i, 2950 + i, 2000),
      sample("coverage.cost", "workspace", 540000, "ms"),
    ];
    records.push(coverage);
  }
  return summarize({ start, end, records, gaps });
}

if (require.main === module) {
  const pages = new Map([
    ["/collective/", render(fixture(), true)],
    ["/collective/single/", render(fixture("single"), true)],
    ["/collective/empty/", render(fixture("empty"), true)],
    ["/collective/checks.html", fs.readFileSync(path.join(__dirname, "checks.html"), "utf8")],
  ]);
  http.createServer((request, response) => {
    const page = pages.get(request.url);
    response.writeHead(page ? 200 : 404, { "Content-Type": "text/html; charset=utf-8" });
    response.end(page ?? "Not found");
  }).listen(8080, "127.0.0.1", () => {
    for (const route of pages.keys()) console.log(`http://127.0.0.1:8080${route}`);
  });
}

module.exports = { fixture };
