import { strict as assert } from "node:assert";
import { VerificationError } from "./public.mjs";
import {
  checkChild, components, endsGroup, filesystemBounds as limits, firstCut, pageExtent,
  partCount, requireValid,
} from "./filesystem.mjs";

function requestError(code) {
  throw new VerificationError(0, code, {}, "Request");
}

// Each proof starts with a fresh budget and declaration set. A shared CID
// costs another visit and must satisfy the context of this occurrence.
export class FilesystemWalk {
  visits = [];
  claims = new Map();

  constructor(reader, source, {
    max_objects = 65_536, max_bytes = 2 * limits.FileBytes, max_work = 2 * limits.FileBytes,
  } = {}) {
    this.reader = reader;
    this.source = source;
    this.remaining = { objects: max_objects, bytes: max_bytes, work: max_work };
    for (const n of Object.values(this.remaining)) assert(Number.isSafeInteger(n) && n >= 0);
  }

  charge(unit, amount) {
    if (amount > this.remaining[unit]) throw new VerificationError("walk", "ResourceLimit", {}, "Local");
    this.remaining[unit] -= amount;
  }

  open(cid, role) {
    this.charge("objects", 1);
    this.visits.push(cid);
    // Count an unsupported attempt but never ask the source for its bytes.
    const raw = /^010120[0-9a-f]{64}$/.test(cid) ? this.source.get(cid) : undefined;
    if (raw) this.charge("bytes", raw.length);
    const envelope = this.reader.objects.verify(cid, raw, "Local");
    const value = this.reader.decode(envelope, { role, claims: this.claims });
    const items = value.entries ?? value.spans ?? value.children ?? value.content;
    this.charge("work", items.length);
    return value;
  }

  directory(cid) {
    const root = this.open(cid, "directory");
    if (root.spans) {
      requireValid(root.spans.length >= 2 && pageExtent(root).names > limits.DirectoryEntries);
    }
    return root;
  }

  *entries(page, query, position = 0, names = new Map(), pages = new Set()) {
    const observe = (name, index) => {
      const key = name.toLowerCase();
      requireValid(!names.has(key) || names.get(key) === index);
      names.set(key, index);
    };
    if (page.entries) {
      for (const entry of page.entries) observe(entry.name, position++);
      yield* page.entries;
      return;
    }

    const selected = [];
    const { spans, height } = page;
    for (const [i, span] of spans.entries()) {
      requireValid(!pages.has(span.cid));
      pages.add(span.cid);
      observe(span.first, position);
      observe(span.last, position + span.names - 1);
      // A gap selects both neighbors. Recursing with the same query then
      // follows their facing edges, left first, all the way to the leaves.
      if (query === undefined || ((i === 0 || spans[i - 1].last < query) &&
          (i === spans.length - 1 || query < spans[i + 1].first))) {
        selected.push({ cid: span.cid, position });
      }
      position += span.names;
    }
    for (const child of selected) {
      const next = this.open(child.cid, height === 1 ? "directory-leaf" : "directory-index");
      yield* this.entries(next, query, child.position, names, pages);
    }
  }

  read(root, { operation, path, range, window }) {
    if (operation === "range" && path === undefined) return this.range(root, range);
    const names = components(path);
    let target = { cid: root, kind: "directory" };
    if (!names.length && operation !== "list") this.directory(root);
    for (const name of names) {
      if (target.kind !== "directory") requestError("NotDirectory");
      const page = this.directory(target.cid);
      let found;
      for (const entry of this.entries(page, name)) {
        if (entry.name === name) found = entry;
      }
      if (!found) return "Absent";
      target = { kind: found.kind, cid: found.cid };
    }
    switch (operation) {
      case "lookup":
        return target;
      case "list": {
        if (target.kind !== "directory") requestError("NotDirectory");
        assert(window === undefined || (Number.isInteger(window) && window >= 1 && window <= 32));
        const entries = [];
        for (const entry of this.entries(this.directory(target.cid))) {
          entries.push(entry);
          if (entries.length === window) break;
        }
        return entries;
      }
      case "file":
      case "range":
        if (target.kind !== "file") requestError("NotFile");
        return operation === "file" ? Buffer.concat(this.parts(target.cid)) : this.range(target.cid, range);
      default:
        assert.fail(`Unknown operation: ${operation}`);
    }
  }

  range(cid, range) {
    return Buffer.concat(this.parts(cid, { range }));
  }

  // Edits need the verified byte stream, not one allocation the size of the file.
  parts(cid, request = {}) {
    const root = this.open(cid, "file");
    if (root.schema === "file-index") {
      const { children, total } = root;
      requireValid(root.height > 1 && children.length >= 2 &&
        (total > limits.FlatBytes || partCount(children) > limits.FlatParts) &&
        children.reduce((sum, child) => sum + child.width, 0) > limits.FileWidth);
    }
    const size = root.total ?? root.content.length;
    const range = "range" in request ? request.range : [0, size];
    if (!Array.isArray(range) || range.length !== 2) requestError("InvalidRange");
    const [start, end] = range;
    if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || start < 0 ||
        start > end || end > size) requestError("InvalidRange");
    if (start === end) return [];

    const pieces = [];
    const cuts = new Map();
    const visit = (node, id, lo, right) => {
      if (node.content) {
        if (node.schema === "data") {
          // Only the cut offset is context-free. Open, charge and check each occurrence.
          if (!cuts.has(id)) cuts.set(id, firstCut(node.content));
          const cut = cuts.get(id);
          requireValid(cut === node.content.length || (right && cut === 0));
        }
        pieces.push(node.content.subarray(Math.max(0, start - lo), Math.min(node.content.length, end - lo)));
        return;
      }
      if (node !== root) {
        const cut = node.children.findIndex((child, i) => endsGroup(i + 1, child.cid)) + 1;
        requireValid(cut === node.children.length || (right && cut === 0));
        if (!right) checkChild(node.height, node.children.at(-1), false);
      }
      for (const [i, child] of node.children.entries()) {
        const hi = lo + child.length;
        if (lo < end && start < hi) {
          const next = this.open(child.cid, node.height > 1 ? "file-index" : "data");
          visit(next, child.cid, lo, right && i === node.children.length - 1);
        }
        lo = hi;
      }
    };
    visit(root, cid, 0, true);
    requireValid(pieces.reduce((sum, part) => sum + part.length, 0) === end - start);
    return pieces;
  }
}
