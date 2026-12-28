"use strict";

const fs = require("node:fs");
const path = require("node:path");

// Retain source lines and balanced delimiters, not braces or attributes in
// comments, strings (including raw strings), character literals or docs.
function tokens(source) {
  const pattern = /\/\/[^\n]*|\/\*|[bc]?r(#*)"[\s\S]*?"\1|"(?:\\[\s\S]|[^"\\])*"|'(?:\\.|[^\\'\n])'|\w+|\S/gu;
  const result = [];
  const stack = [];
  let line = 1;
  let newline = source.indexOf("\n");
  for (let match; (match = pattern.exec(source));) {
    const word = match[0];
    if (word.startsWith("//")) continue;
    if (word === "/*") {
      const delimiter = /\/\*|\*\//g;
      delimiter.lastIndex = pattern.lastIndex;
      for (let depth = 1; depth;) {
        const next = delimiter.exec(source);
        if (!next) throw new Error("unterminated Rust comment");
        depth += next[0] === "/*" ? 1 : -1;
      }
      pattern.lastIndex = delimiter.lastIndex;
      continue;
    }
    while (newline !== -1 && newline < match.index) {
      newline = source.indexOf("\n", newline + 1);
      line++;
    }
    const token = { word, line };
    if ("([{".includes(word)) stack.push(token);
    if (")]}".includes(word)) stack.pop().end = result.length;
    result.push(token);
  }
  return result;
}

function enabled(expr, flags, inactive) {
  const parts = expr.match(/\w+(?:="[^"]*")?|[()]/g);
  let i = 0;
  function predicate() {
    const name = parts[i++];
    if (parts[i] !== "(") {
      if (name.startsWith("target_os=") && !flags.has(name)) inactive.add(name);
      return flags.has(name);
    }
    const args = [];
    i++;
    while (i < parts.length && parts[i] !== ")") args.push(predicate());
    i++;
    if (name === "not") return !args[0];
    if (name === "all") return args.every(Boolean);
    if (name === "any") return args.some(Boolean);
    throw new Error("unsupported Rust cfg predicate");
  }
  return predicate();
}

// An attribute can guard a whole module, a single method, a statement, a
// field or a match arm. Skip nested groups before looking for its terminator.
function itemEnd(items, start) {
  let declaration = false;
  for (let i = start; i < items.length; i++) {
    const { word, end } = items[i];
    if (["fn", "impl", "struct", "enum", "trait", "mod"].includes(word)) declaration = true;
    if (word === ";" || (word === "," && !declaration)) return i;
    if (")]}".includes(word)) return i - 1;
    if (word === "{" && items[end + 1]?.word !== "else") return end;
    if (end !== undefined) i = end;
  }
  return items.length - 1;
}

function analyze(source, flags, inactive) {
  const items = tokens(source);
  const excluded = new Set();
  const modules = [];
  let expected = false;
  for (let i = 0; i < items.length; i++) {
    const { word, line } = items[i];
    if (word === "#") {
      const inner = items[i + 1]?.word === "!";
      const open = i + (inner ? 2 : 1);
      if (items[open]?.word !== "[") continue;
      const end = items[open].end;
      const attr = items.slice(open + 1, end).map((t) => t.word).join("");
      if (/^(?:[\w:]+::)?(?:test|bench)(?:\(|$)/.test(attr) ||
          (attr.startsWith("cfg(") && !enabled(attr.slice(4, -1), flags, inactive))) {
        if (inner) return null;
        i = itemEnd(items, end + 1);
        for (let n = line; n <= items[i].line; n++) excluded.add(n);
      } else {
        i = end;
      }
    } else if (word === "mod" && items[i + 2]?.word === ";") {
      modules.push(items[i + 1].word);
    } else if (!expected && word === "fn" && /^\w+$/.test(items[i + 1]?.word)) {
      // Re-export and trait-declaration-only files need not have counters.
      expected = items[itemEnd(items, i)].word === "}";
    }
  }
  return { modules, excluded, expected, length: source.split("\n").length };
}

const omit = /^(?:tests?|.*_tests?|test_fixtures?|fixtures|bench(?:es|marks?)?|examples?|generated)$/;
const probes = {
  "collective-cli": "match parse_command(env::args_os().skip(1))",
  "collective-sim-cli": "match parse_cli_args(env::args().skip(1))",
};

// Follow production module declarations from Cargo targets. This also drops
// test-only subtrees with ordinary names, e.g. collective-object's candidate.
function productionScope(metadata, cfg) {
  const root = metadata.workspace_root;
  const files = new Map();
  const crates = [];
  const isolated = [];
  const inactive = new Set();
  const members = new Set(metadata.workspace_members);
  const features = new Map(metadata.resolve.nodes.map((node) => [node.id, node.features]));
  for (const pkg of metadata.packages) {
    if (!members.has(pkg.id) || pkg.name === "collective-parity") continue;
    if (pkg.metadata.collective.runtime === "isolated") {
      isolated.push(pkg.name);
      continue;
    }
    crates.push(pkg.name);
    const active = features.get(pkg.id);
    const flags = new Set([...cfg, "coverage", ...active.map((name) => `feature="${name}"`)]);
    for (const name of Object.keys(pkg.features)) {
      if (name !== "default" && !active.includes(name)) inactive.add(`${pkg.name}:${name}`);
    }
    function visit(filename, top = false) {
      const file = path.relative(root, filename);
      if (files.has(file) || !/^crates\/[\w-]+\/src\/[\w/-]+\.rs$/.test(file)) return;
      const source = fs.readFileSync(filename, "utf8");
      if (/^\/\/[^\n]*@generated/m.test(source)) return;
      const info = analyze(source, flags, inactive);
      if (!info) return;
      if (top && probes[pkg.name]) {
        info.probe = 1 + source.split("\n").findIndex((line) => line.trimStart().startsWith(probes[pkg.name]));
      }
      files.set(file, { ...info, crate: pkg.name });
      const dir = top || path.basename(file) === "mod.rs" ? path.dirname(filename) : filename.slice(0, -3);
      for (const name of info.modules) {
        if (omit.test(name)) continue;
        const base = path.join(dir, name);
        visit(fs.existsSync(`${base}.rs`) ? `${base}.rs` : path.join(base, "mod.rs"));
      }
    }
    for (const target of pkg.targets) {
      if (target.kind.some((kind) => kind === "lib" || kind === "bin") &&
          (target["required-features"] ?? []).every((name) => active.includes(name))) {
        visit(target.src_path, true);
      }
    }
  }
  return { root, files, crates: crates.sort(), isolated: isolated.sort(), inactive: [...inactive].sort() };
}

module.exports = { productionScope };
