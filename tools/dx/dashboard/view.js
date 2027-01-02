"use strict";

function range(data, limit) {
  const days = limit === "all" ? data.days : data.days.slice(-Number(limit));
  const gaps = new Map();
  for (const gap of data.gaps) {
    if (gap.day < days[0]) continue;
    const key = `${gap.source} ${gap.day}`;
    if (!gaps.has(key)) gaps.set(key, []);
    gaps.get(key).push(gap);
  }
  return { days, gaps };
}

function sourceStatus(data, { days, gaps }, source, today) {
  const measured = new Set(data.charts.filter((c) => c.source === source).flatMap((c) => Object.keys(c.days)));
  const last = data.days.findLast((day) => measured.has(day));
  const stale = Boolean(last) && (last < data.days.at(-1) || Date.parse(last) < Date.parse(today) - 86400000);
  const counts = {};
  for (const day of days) {
    for (const { status } of gaps.get(`${source} ${day}`) ?? []) counts[status] = (counts[status] ?? 0) + 1;
  }
  const summary = Object.entries(counts).map(([status, count]) => `${count} ${status}`).join(", ");
  return { last, stale, summary, count: days.filter((day) => measured.has(day)).length };
}

const seconds = (ms) => `${ms / 1000} s`;
const value = (point) => point.runs ? seconds(point.median) : `${point.percent.toFixed(2)}% (${point.hits}/${point.total})`;
const samples = (point) => `n = ${point.count ?? 1}`;

function comparison(chart, days, point, reference) {
  const matching = (day) => chart.days[day]?.find((p) => p.segment === point.segment);
  const day = reference || days.findLast((d) => d < point.day && matching(d));
  if (!day) return "No earlier comparable day in range.";
  if (day === point.day) return "Same day selected.";
  if (!chart.days[day]) return `No measurement on ${day}.`;
  const previous = matching(day);
  if (!previous) return `Not comparable with ${day}: recipe or environment changed.`;
  const delta = point.runs ? point.median - previous.median : point.percent - previous.percent;
  const change = point.runs ? seconds(delta) : `${delta.toFixed(2)} percentage points`;
  return `${delta > 0 ? "+" : ""}${change} vs ${day} (${value(previous)}, ${samples(previous)})`;
}

function plot(chart, days) {
  const readings = days.flatMap((day, index) => (chart.days[day] ?? []).map((point) => ({ point, index })));
  const max = chart.source === "coverage" ? 100 :
    Math.max(1, Math.ceil(readings.reduce((m, r) => Math.max(m, r.point.median), 0) / 1000));
  const x = (i) => days.length === 1 ? 50 : 3 + 94 * i / (days.length - 1);
  const points = readings.map(({ point, index }, i) => {
    const prior = readings[i - 1];
    const join = prior?.index === index - 1 && prior.point.segment === point.segment;
    return { point, x: x(index), y: 110 - 100 * (point.percent ?? point.median / 1000) / max, join };
  });
  return { max, points, x };
}

function element(tag, text, style) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (style) node.className = style;
  return node;
}

function svg(tag, attributes) {
  const node = document.createElementNS("http://www.w3.org/2000/svg", tag);
  for (const [key, value] of Object.entries(attributes)) node.setAttribute(key, value);
  return node;
}

function graph(chart, days, selected, inspect) {
  const { max, points, x } = plot(chart, days);
  if (!points.length) return element("p", "No measurements in this range.", "note");
  const figure = element("div", undefined, "plot");
  const scale = element("div", undefined, "axis");
  const axis = element("div", undefined, "dates");
  axis.append(element("span", days[0]));
  if (days.length > 1) axis.append(element("span", days.at(-1)));
  const breaks = points.filter(({ point }) => point.breaks.length).length;
  const label = `${chart.title}: ${points.length} measurements, ${breaks} condition breaks. See daily table for values.`;
  const canvas = svg("svg", { role: "img", "aria-label": label });
  for (const [i, tick] of [max, max / 2, 0].entries()) {
    scale.append(element("span", `${tick}${chart.source === "coverage" ? "%" : " s"}`));
    const y = 10 + i * 50;
    canvas.append(svg("line", { x1: 0, x2: "100%", y1: y, y2: y, class: "gridline" }));
  }
  const cursor = `${x(days.indexOf(selected))}%`;
  canvas.append(svg("line", { x1: cursor, x2: cursor, y1: 0, y2: 120, class: "cursor" }));
  for (const [i, p] of points.entries()) {
    if (p.join) {
      const prior = points[i - 1];
      canvas.append(svg("line", { x1: `${prior.x}%`, y1: prior.y, x2: `${p.x}%`, y2: p.y, class: "trace" }));
    }
  }
  for (const { point, x, y } of points) {
    const change = point.breaks.length > 0;
    const dot = svg("circle", { cx: `${x}%`, cy: y, r: change || point.day === selected ? 4 : days.length > 60 ? 2 : 3,
      class: change ? "break" : "point" });
    const title = svg("title", {});
    title.textContent = `${point.day}: ${value(point)}, ${samples(point)}`;
    dot.append(title);
    canvas.append(dot);
  }
  canvas.onclick = (event) => {
    const box = canvas.getBoundingClientRect();
    const offset = (100 * (event.clientX - box.left) / box.width - 3) / 94;
    inspect(days[Math.round(Math.max(0, Math.min(1, offset)) * (days.length - 1))]);
  };
  figure.append(scale, canvas, axis);
  return figure;
}

function evidence(run, revisions) {
  const repo = "https://github.com/timfpark/collective";
  const links = element("div");
  const action = element("a", `Run ${run}`);
  action.href = `${repo}/actions/runs/${run}`;
  links.append(action);
  const sha = revisions[run];
  if (sha) {
    const commit = element("a", sha.slice(0, 8));
    commit.href = `${repo}/commit/${sha}`;
    commit.setAttribute("aria-label", `Revision ${sha}`);
    commit.title = sha;
    links.append(" / ", commit);
  }
  return links;
}

function tableRows(chart, { days, gaps }, selected, revisions) {
  const rows = document.createDocumentFragment();
  for (const day of days.toReversed()) {
    for (const point of chart.days[day] ?? [null]) {
      const tr = element("tr");
      if (day === selected) tr.setAttribute("aria-current", "date");
      const heading = element("th", day);
      heading.scope = "row";
      const links = element("td");
      const notes = element("td", undefined, "alert");
      if (point) {
        for (const run of point.runs ?? [point.run]) links.append(evidence(run, revisions));
        if (point.breaks.length) notes.append(element("div", `Break: ${point.breaks.join(", ")}`));
      }
      for (const gap of gaps.get(`${chart.source} ${day}`) ?? []) {
        const note = element("div", gap.status);
        if (gap.run) note.append(evidence(gap.run, revisions));
        notes.append(note);
      }
      tr.append(heading, element("td", point ? value(point) : "No measurement"),
        element("td", point ? point.count ?? 1 : "-"), links, notes);
      rows.append(tr);
    }
  }
  return rows;
}

function dashboard(data) {
  const byId = (id) => document.getElementById(id);
  const day = byId("day");
  const compare = byId("compare");
  const scope = byId("scope");
  const measure = byId("measure");
  const today = new Date().toISOString().slice(0, 10);
  const latest = data.days.findLast((d) => data.charts.some((c) => c.days[d]));
  byId("example").hidden = !data.example;
  byId("updated").textContent = `Last updated: ${data.updated.slice(0, 16).replace("T", " ")} UTC`;
  byId("measured").textContent = `Last measured: ${latest ? `${latest} UTC` : "no data"}`;
  scope.add(new Option("Workspace", "workspace"));
  for (const c of data.charts) {
    measure.add(new Option(c.title, c.title));
    if (c.metric === "coverage.lines" && c.scope !== "workspace") scope.add(new Option(c.scope, c.scope));
  }

  let view;
  function table() {
    const chart = data.charts.find((c) => c.title === measure.value);
    byId("caption").textContent = `${chart.title} / ${byId("range").textContent}`;
    byId("value").textContent = chart.source === "coverage" ? "Coverage (hits/total)" : "Median";
    const rows = byId("rows");
    rows.replaceChildren(tableRows(chart, view, day.value, data.revisions));
    const region = rows.closest(".scroll");
    region.scrollTop = rows.querySelector("[aria-current]").offsetTop - region.clientHeight / 2;
  }

  function card(chart) {
    const panel = element("article", undefined, "panel");
    const head = element("div", undefined, "row");
    const link = element("a", "Daily table");
    link.href = "#daily";
    link.setAttribute("aria-label", `Daily table: ${chart.title}`);
    link.onclick = (event) => {
      event.preventDefault();
      measure.value = chart.title;
      table();
      byId("daily").scrollIntoView();
      measure.focus({ preventScroll: true });
    };
    head.append(element("h3", chart.title), link);
    panel.append(head);
    const selected = day.value;
    const readings = chart.days[selected] ?? [];
    if (!readings.length) panel.append(element("strong", `${selected}: no measurement`, "note"));
    for (const point of readings) {
      const line = element("div");
      line.append(element("span", value(point), "reading"), element("span", `${selected}, ${samples(point)}`, "note"));
      panel.append(line, element("p", comparison(chart, view.days, point, compare.value), "note"));
      if (point.breaks.length) panel.append(element("p", `Break: ${point.breaks.join(", ")}`, "alert"));
    }
    const gaps = view.gaps.get(`${chart.source} ${selected}`);
    if (gaps) panel.append(element("p", `Source gaps: ${gaps.map((g) => g.status).join(", ")}`, "alert"));
    panel.append(graph(chart, view.days, selected, (picked) => {
      day.value = picked;
      refresh();
    }));
    return panel;
  }

  function refresh() {
    table();
    if (!view.days.includes(latest)) {
      byId("selection").textContent = "No measurements in this range. See the table for gaps.";
      return;
    }
    const charts = data.charts.filter((c) => c.source !== "coverage" || c.scope === "workspace" || c.scope === scope.value);
    byId("selection").textContent = `${day.value} minus ${compare.value || "the previous comparable day"}`;
    for (const id of ["release", "edit", "check", "coverage"]) {
      const group = charts.filter((c) => c.source === "build" ? c.metric === `build.${id}` : c.source === id);
      byId(id).replaceChildren(...group.map(card));
    }
  }

  function choose(button) {
    for (const b of byId("ranges").children) b.setAttribute("aria-pressed", b === button);
    view = range(data, button.value);
    const { days } = view;
    byId("range").textContent = `${days[0]}${days.length > 1 ? ` to ${days.at(-1)}` : ""} UTC`;
    for (const el of document.querySelectorAll(".charts, #legend")) el.hidden = !days.includes(latest);
    byId("sources").replaceChildren();
    for (const [source, title] of Object.entries({ build: "Builds", check: "Checks", coverage: "Coverage" })) {
      const { last, stale, summary, count } = sourceStatus(data, view, source, today);
      const status = element("div");
      status.append(element("strong", `${title}: ${count}/${days.length} days measured`),
        element("div", `${stale ? "Stale. " : ""}Last measured: ${last ?? "no data"}`, stale ? "alert" : "note"));
      if (summary) status.append(element("div", `Gaps: ${summary}`, "alert"));
      byId("sources").append(status);
    }
    const options = () => days.toReversed().map((d) => new Option(d, d));
    const picked = day.value;
    const reference = compare.value;
    day.replaceChildren(...options());
    day.value = days.includes(picked) ? picked : days.includes(latest) ? latest : days.at(-1);
    compare.replaceChildren(new Option("Previous comparable day", ""), ...options());
    if (days.includes(reference)) compare.value = reference;
    refresh();
  }

  for (const button of byId("ranges").children) button.onclick = () => choose(button);
  day.onchange = compare.onchange = scope.onchange = refresh;
  measure.onchange = table;
  choose(document.querySelector("[aria-pressed=true]"));
}

if (typeof module !== "undefined") module.exports = { range, sourceStatus, value, comparison, plot };
else dashboard(JSON.parse(document.getElementById("history").textContent));
