// Exercise the candidate's fixture outcomes, not an independently qualified reader.
import { Input, VerificationError, checkLinks } from "./public.mjs";
import {
  anchor, bounds, core, firstCut, linksOf, namespace, types, validName,
} from "./filesystem-fixtures.mjs";

function requireValid(ok) {
  if (!ok) throw new VerificationError(6, "MalformedEncoding");
}

function requireRole(ok) {
  if (!ok) throw new VerificationError(6, "WrongEntityType");
}

function limit(field, actual) {
  if (actual > bounds[field]) {
    throw new VerificationError(6, "BoundsExceeded", { field, actual, limit: bounds[field] });
  }
}

function positive(n) {
  requireValid(n > 0);
  return n;
}

function agree(seen, key, claim) {
  if (seen.has(key)) requireValid(seen.get(key) === claim);
  else seen.set(key, claim);
}

function name(input) {
  const value = input.take(input.count(1, bounds.NameBytes, "NameBytes")).toString("latin1");
  requireValid(validName(value));
  return value;
}

function readDirectory(input, schema) {
  const names = new Map();
  if (schema !== "directory-index") {
    const field = schema === "directory" ? "DirectoryEntries" : "LeafEntries";
    const n = input.count(8, bounds[field], field);
    if (schema === "directory-leaf") positive(n);
    const kinds = new Map();
    const entries = [];
    for (let i = 0; i < n; i++) {
      const key = name(input);
      const kind = ["file", "directory"][input.byte()];
      requireValid(kind !== undefined);
      const cid = input.taggedCid();
      requireValid(!i || entries[i - 1].name < key);
      agree(names, key.toLowerCase(), i);
      agree(kinds, cid, kind);
      entries.push({ name: key, kind, cid });
    }
    return { schema, entries };
  }
  const height = positive(input.count(0, bounds.DirectoryHeight, "DirectoryHeight"));
  const width = positive(input.count(10, bounds.DirectoryWidth, "DirectoryWidth"));
  const capacity = bounds.LeafEntries * bounds.DirectoryWidth ** (height - 1);
  const spans = [];
  let position = 0;
  for (let i = 0; i < width; i++) {
    const count = positive(input.count(0, capacity, "DirectoryNames"));
    const first = name(input);
    const last = name(input);
    const cid = input.taggedCid();
    requireValid(i === width - 1 || count === capacity);
    requireValid(count === 1 ? first === last : first < last);
    requireValid(!i || spans[i - 1].last < first);
    requireValid(!spans.some(span => span.cid === cid));
    agree(names, first.toLowerCase(), position);
    position += count;
    agree(names, last.toLowerCase(), position - 1);
    spans.push({ names: count, first, last, cid });
  }
  return { schema, height, spans };
}

function extent(child, height, right) {
  const n = child.parts ?? 1;
  requireValid(child.length <= n * bounds.DataBytes);
  requireValid(child.length >= n * 65_536 - (right ? 65_535 : 0));
  if (height > 1) {
    if (!right) requireValid(child.width >= 8);
    const full = child.width - (right ? 1 : 0);
    requireValid(n >= full * 8 ** (height - 2) + (right ? 1 : 0));
  }
}

function readManifest(input, schema) {
  const indexed = schema === "file-index";
  const height = indexed ? positive(input.count(0, bounds.FileHeight, "FileHeight")) : 1;
  const bytes = indexed ? "FileBytes" : "FlatBytes";
  const total = positive(input.count(0, bounds[bytes], bytes));
  if (!indexed) requireValid(total > bounds.InlineBytes);
  const width = indexed ? "FileWidth" : "FlatParts";
  const n = positive(input.count(height === 1 ? 6 : 8, bounds[width], width));
  const seen = new Map();
  const children = [];
  let length = 0;
  let parts = 0;
  for (let i = 0; i < n; i++) {
    const field = height === 1 ? "DataBytes" : "FileBytes";
    const child = { length: positive(input.count(0, bounds[field], field)) };
    if (height > 1) {
      child.width = positive(input.count(0, bounds.FileWidth, "FileWidth"));
      child.parts = positive(input.count(0, bounds.FileParts, "FileParts"));
      requireValid(child.parts <= child.width * bounds.FileWidth ** (height - 2));
    }
    child.cid = input.taggedCid();
    agree(seen, child.cid, `${child.length}:${child.width}:${child.parts}`);
    extent(child, height, i === n - 1);
    length += child.length;
    parts += child.parts ?? 1;
    limit(bytes, length);
    limit("FileParts", parts);
    children.push(child);
  }
  requireValid(length === total);
  return indexed ? { schema, height, total, children } : { schema, total, children };
}

export function decode(cid, raw, options = {}) {
  const envelope = core.verify(cid, raw, options.source);
  const { schema, fields } = core.entity(envelope, options);
  const type = schema.type;
  if (schema.namespace_uuid !== namespace || schema.version !== "1" || !types.includes(type)) {
    throw new VerificationError(6, "UnsupportedSchema", { cid, ...schema });
  }
  if (type === "file-index") {
    limit("IndexRawBytes", raw.length);
    limit("IndexEntityBytes", raw.length - envelope.envelopeLength - 4);
  }
  const input = new Input(fields, 6, core.ids);
  let value;
  if (type === "data" || type === "inline-file") {
    const field = type === "data" ? "DataBytes" : "InlineBytes";
    const content = input.take(input.count(1, bounds[field], field));
    if (type === "data") positive(content.length);
    value = { schema: type, content };
  } else if (type === "file-index" || type === "flat-file") {
    value = readManifest(input, type);
  } else {
    value = readDirectory(input, type);
  }
  input.end();
  checkLinks(envelope.links, linksOf(value));
  return value;
}

function directoryProof(open, kinds, root, query, window = bounds.DirectoryNames) {
  const pages = new Set();
  const names = new Map();
  const result = [];
  function visit(cid, base, expected) {
    const { schema, height, entries, spans } = open(cid);
    if (expected) {
      requireRole(schema === (expected.height ? "directory-index" : "directory-leaf"));
      requireValid((height ?? 0) === expected.height);
      const count = entries?.length ?? spans.reduce((n, span) => n + span.names, 0);
      requireValid(count === expected.names);
      requireValid((entries?.[0].name ?? spans[0].first) === expected.first);
      requireValid((entries?.at(-1).name ?? spans.at(-1).last) === expected.last);
    } else {
      requireRole(schema === "directory" || schema === "directory-index");
      if (spans) {
        requireValid(spans.length > 1
          && spans.reduce((n, span) => n + span.names, 0) > bounds.DirectoryEntries);
      }
    }
    if (entries) {
      for (const [i, entry] of entries.entries()) {
        agree(names, entry.name.toLowerCase(), base + i);
        agree(kinds, entry.cid, entry.kind);
        if (query === undefined || entry.name === query) result.push(entry);
      }
      return;
    }
    let position = base;
    const children = spans.map(span => {
      requireValid(!pages.has(span.cid));
      pages.add(span.cid);
      const start = position;
      agree(names, span.first.toLowerCase(), start);
      position += span.names;
      agree(names, span.last.toLowerCase(), position - 1);
      return { ...span, start, height: height - 1 };
    });
    let selected = children;
    if (query !== undefined) {
      const i = children.findIndex(span => span.last >= query);
      if (i < 0) selected = children.slice(-1);
      else if (i > 0 && query < children[i].first) selected = children.slice(i - 1, i + 1);
      else selected = [children[i]];
    }
    for (const child of selected) {
      if (result.length >= window) break;
      visit(child.cid, child.start, child);
    }
  }
  visit(root, 0);
  return result.slice(0, window);
}

function request(ok, code) {
  if (!ok) throw new VerificationError(0, code, {}, "Request");
}

function rangeProof(open, kinds, root, [start, end]) {
  const file = open(root);
  requireRole(["inline-file", "flat-file", "file-index"].includes(file.schema));
  const total = file.content?.length ?? file.total;
  if (file.height) {
    const parts = file.children.reduce((n, child) => n + (child.parts ?? 1), 0);
    requireValid(parts > bounds.FlatParts || total > bounds.FlatBytes);
    requireValid(file.children.length > 1
      && file.children.reduce((n, child) => n + child.width, 0) > bounds.FileWidth);
  }
  request(Number.isSafeInteger(start) && Number.isSafeInteger(end)
    && start >= 0 && start <= end && end <= total, "InvalidRange");
  if (start === end) return "";
  if (file.content) return file.content.toString("hex", start, end);
  const seen = new Map();
  const output = [];
  function visit(node, base, right) {
    const { height = 1, children } = node;
    if (node !== file) {
      const cut = children.findIndex((child, i) => i >= 7 && anchor(child.cid));
      if (cut >= 0) requireValid(cut === children.length - 1);
      else requireValid(right || children.length === bounds.FileWidth);
    }
    for (const [i, child] of children.entries()) {
      extent(child, height, right && i === children.length - 1);
      agree(kinds, child.cid, height === 1 ? "data" : "file");
      agree(seen, child.cid, `${height}:${child.length}:${child.width}:${child.parts}`);
    }
    let lo = base;
    for (const [i, child] of children.entries()) {
      const hi = lo + child.length;
      const last = right && i === children.length - 1;
      if (lo < end && start < hi) {
        const value = open(child.cid);
        if (height === 1) {
          requireRole(value.schema === "data");
          requireValid(value.content.length === child.length);
          const cut = firstCut(value.content);
          requireValid(cut === child.length || (!cut && last));
          output.push(value.content.subarray(Math.max(start, lo) - lo, Math.min(end, hi) - lo));
        } else {
          requireRole(value.schema === "file-index");
          requireValid(value.height === height - 1 && value.total === child.length);
          requireValid(value.children.length === child.width);
          requireValid(value.children.reduce((n, c) => n + (c.parts ?? 1), 0) === child.parts);
          visit(value, lo, last);
        }
      }
      lo = hi;
    }
  }
  visit(file, 0, true);
  return Buffer.concat(output).toString("hex");
}

export function read(store, { root, path, operation, range, window, max_objects }, visits) {
  const kinds = new Map();
  function open(cid) {
    if (visits.length === max_objects) throw new VerificationError("walk", "ResourceLimit", {}, "Local");
    visits.push(cid);
    return decode(cid, store.get(cid), { source: "Local" });
  }
  if (path === undefined) return rangeProof(open, kinds, root, range);
  const components = path === "" ? [] : path.split("/");
  request(path.length <= bounds.PathBytes && components.length <= bounds.Components
    && components.every(validName), "InvalidPath");
  let entry = { kind: "directory", cid: root };
  for (const component of components) {
    request(entry.kind === "directory", "NotDirectory");
    [entry] = directoryProof(open, kinds, entry.cid, component);
    if (!entry) return "Absent";
  }
  if (operation === "range") {
    request(entry.kind === "file", "NotFile");
    return rangeProof(open, kinds, entry.cid, range);
  }
  if (operation === "list") {
    request(entry.kind === "directory", "NotDirectory");
    return directoryProof(open, kinds, entry.cid, undefined, window);
  }
  if (!components.length) directoryProof(open, kinds, root, undefined, 0);
  return { kind: entry.kind, cid: entry.cid };
}
