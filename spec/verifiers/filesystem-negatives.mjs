// Deliberate encoding faults for the release replay. Construct each field
// (including invalid ones) afresh; the independent reader never imports this.
import { strict as assert } from "node:assert";
import { binary, text, u } from "./fixtures.mjs";
import { core, encode, namespace } from "./filesystem-fixtures.mjs";

function frame(type, fields, {
  links = [], ns = namespace, version = 1, envelope = 1, serialization = 1,
} = {}) {
  return Buffer.concat([
    Buffer.of(envelope), u(links.length), ...links.map(binary), Buffer.of(1, serialization, 0, 0),
    binary(ns), text(type), u(version), ...fields,
  ]);
}

export function negatives(cases, cid, values) {
  const expected = new Map(cases.map(({ id, expected_error }) => [id, expected_error]));
  const rows = [];
  function bad(id, raw, details, key = core.cid(raw)) {
    const issue = expected.get(id);
    assert(issue, id);
    expected.delete(id);
    const { step, fault, code } = issue;
    if (!details) assert(!("cid" in issue || "computed_cid" in issue || "missing" in issue));
    const expected_error = details ? { step, fault, code, ...details } : issue;
    rows.push({ id, raw, key, keyed: id === "caller-expects-key" || undefined, expected_error });
  }
  function unsupported(id, type, ns, version, fields, links = []) {
    const raw = frame(type, fields, { ns, version, links });
    const key = core.cid(raw);
    const expected_error = {
      step: 6, fault: "PostCid", code: "UnsupportedSchema", cid: key,
      namespace_uuid: ns, type, version: String(version),
    };
    rows.push({ id, raw, key, expected_error });
    expected.delete(id);
    return key;
  }
  const ref = id => binary("00" + cid(id));
  const page = cid("page");
  const empty = cid("empty-file");
  const dir = (...fields) => frame("directory", fields);
  const index = (...fields) => frame("directory-index", fields);
  const flat = (...fields) => frame("flat-file", fields);
  const file = (...fields) => frame("file-index", fields);
  const overflow = binary("ff".repeat(9) + "02");
  const damage = frame("inline-file", [u(0)], { envelope: 0 });
  bad("wrong-cid-before-envelope", damage, { computed_cid: core.cid(damage) }, empty);
  bad("matching-cid-bad-envelope", damage);
  bad("draft-serialization", frame("inline-file", [text("1890")], { serialization: 0x82 }));
  bad("unknown-serialization", frame("inline-file", [text("1890")], { serialization: 2 }));
  bad("caller-expects-key", dir(u(0)));
  bad("unsorted-links", frame("directory", [u(0)], { links: [page, empty].sort().reverse() }));
  bad("duplicate-links", frame("directory", [u(0)], { links: [empty, empty] }));
  unsupported("future-schema", "directory", namespace, 2, [Buffer.of(128)]);
  unsupported("draft-namespace", "directory", "e37cce6b9a644e45b790f50720473168", 1, [Buffer.of(128)]);
  bad("overlong-count", dir(Buffer.of(128, 0)));
  bad("overlong-name", dir(u(1), Buffer.of(129, 0, 97, 0), ref("page")));
  bad("overflow-count", dir(overflow));
  bad("truncated-count", file(Buffer.of(128)));
  bad("truncated-name", dir(u(1), u(255), Buffer.alloc(10)));
  bad("overflow-name", dir(u(1), u((1n << 64n) - 1n)));
  bad("truncated-ref", frame("directory-leaf", [u(1), text("a"), u(0), ref("page").subarray(0, -1)]));
  bad("trailing-octet", frame("inline-file", [u(0), u(0)]));
  bad("bad-tag", dir(u(1), text("a"), Buffer.of(0, 2), binary(page)));
  bad("keyed-entry", dir(u(1), text("a"), Buffer.of(0, 1), binary(page)));
  bad("draft-child", dir(u(1), text("a"), u(0), binary("0081" + page.slice(2))));
  bad("missing-link", dir(u(1), text("a"), u(0), ref("page")), { missing: [page], extra: [] });
  bad("extra-link", frame("data", [u(1), Buffer.of(127)], { links: [page] }), { missing: [], extra: [page] });
  bad("both-link-differences", frame("flat-file", [u(65536), u(1), u(65536), ref("anchor")],
    { links: [cid("minimum")] }), { missing: [cid("anchor")], extra: [cid("minimum")] });
  bad("name-overflow", dir(u(1), u(256), Buffer.alloc(8)));
  bad("non-ascii", dir(u(1), u(1), Buffer.of(255, 0), ref("page")));
  bad("unknown-kind", dir(u(1), text("a"), u(2), ref("page")));
  for (const [id, name] of [
    ["empty-name", ""], ["dot", "."], ["dot-dot", ".."], ["trailing-dot", "end."],
    ["device-extension", "cOM0.txt"], ["separator", "a/b"], ["control", "a\0b"],
  ]) bad(id, frame("directory", [u(1), text(name), u(0), ref("page")], { links: [page] }));
  bad("out-of-order", encode({ schema: "directory", entries: values.get("chapter").entries.toReversed() }));
  const entry = (name, kind = "file") => ({ name, kind, cid: page });
  bad("duplicate-name", encode({ schema: "directory", entries: [entry("a"), entry("a")] }));
  bad("case-collision", encode({ schema: "directory", entries: [entry("A"), entry("B"), entry("a")] }));
  bad("kind-conflict", encode({ schema: "directory", entries: [entry("a"), entry("b", "directory")] }));
  bad("too-many-names", dir(u(257)));
  bad("empty-leaf", frame("directory-leaf", [u(0)]));
  bad("too-many-leaf-entries", frame("directory-leaf", [u(33)]));
  bad("directory-height-zero", index(u(0)));
  bad("directory-height-six", index(u(6)));
  bad("directory-width-zero", index(u(1), u(0)));
  bad("directory-width-nine", index(u(1), u(9)));
  bad("span-over-capacity", index(u(1), u(1), u(33), Buffer.alloc(10)));
  const tree = values.get("names-257");
  const [left, right] = tree.spans;
  const spans = (a, b) => encode({ ...tree, spans: [a, b] });
  bad("short-nonfinal", spans({ ...left, names: 255 }, right));
  bad("overlap", spans(left, { ...right, first: left.last, last: left.last }));
  bad("repeated-page", spans(left, { ...right, cid: left.cid }));
  bad("bad-singleton", spans(left, { ...right, last: "z" }));
  bad("fence-case", spans({ ...left, first: right.first.toUpperCase() }, right));
  bad("inline-overflow", frame("inline-file", [u(16385)]));
  bad("empty-data", frame("data", [u(0)]));
  bad("huge-data", frame("data", [u(1048577)]));
  bad("short-data", frame("data", [u(2), u(0)]));
  bad("long-integer", flat(binary("80818100")));
  bad("flat-under-cutoff", frame("flat-file", [u(16384), u(1), u(16384), ref("inline-limit")],
    { links: [cid("inline-limit")] }));
  bad("flat-overflow", flat(u(268435457)));
  bad("too-many-parts", flat(u(268435456), u(257)));
  bad("no-parts", flat(u(16385), u(0)));
  bad("zero-length", flat(u(16385), u(1), u(0), ref("tail")));
  bad("overflow-part", flat(u(16385), u(1), overflow, ref("tail")));
  bad("overlarge-part", flat(u(16385), u(1), u(1048577), ref("tail")));
  bad("truncated-part", flat(u(16385), u(1), u(16385), binary("00010120")));
  bad("keyed-part", flat(u(65536), u(1), u(65536), binary("01" + cid("anchor"))));
  const part = (id, length) => ({ length, cid: cid(id) });
  bad("inconsistent-part", encode({ schema: "flat-file", total: 131073,
    children: [part("anchor", 65536), part("anchor", 65537)] }));
  bad("wrong-sum", encode({ ...values.get("repeat"), total: 200000 }));
  bad("short-before-end", encode({ schema: "flat-file", total: 65537,
    children: [part("tail", 1), part("anchor", 65536)] }));
  bad("file-height-zero", file(u(0)));
  bad("file-height-five", file(u(5)));
  bad("file-overflow", file(u(4), u(1073741825)));
  bad("file-width-zero", file(u(1), u(1), u(0)));
  bad("file-width-seventeen", file(u(1), u(1), u(17)));
  bad("child-width-overflow", file(u(2), u(1), u(1), u(1), u(17), Buffer.alloc(8)));
  bad("child-count-overflow", file(u(4), u(1), u(1), u(1), u(1), u(16385), Buffer.alloc(8)));
  bad("index-2049", Buffer.concat([encode(values.get("index-2048")), u(0)]));
  const child = (id, width, parts) => ({ ...part(id, values.get(id).total), width, parts });
  const parent = (height, ...children) => encode({
    schema: "file-index", height, total: children.reduce((n, c) => n + c.length, 0), children,
  });
  bad("impossible-occurrences", parent(2, child("eight", 8, 9)));
  bad("short-child-width", parent(2, child("one", 1, 1), child("eight", 8, 8)));
  bad("conflicting-width", parent(3, child("sixty-four", 8, 64), child("sixty-four", 9, 64)));
  bad("impossible-width", parent(3, child("sixty-four", 9, 64), child("one-parent", 1, 1)));
  assert.equal(expected.size, 0);

  // Seven formerly valid, CID-matching stand-ins, never decoder registrations.
  const retired = "cd141aa5c3a745ef9d857216e6390c5a";
  const old = (type, fields, links) => unsupported(`retired-${type}`, type, retired, 1, fields, links);
  const blank = old("inline-file", [u(0)]);
  old("directory", [u(0)]);
  const name = text("n0000256");
  const leaf = old("directory-leaf", [u(1), name, u(0), binary("00" + blank)], [blank]);
  old("directory-index", [u(1), u(1), u(1), name, name, binary("00" + leaf)], [leaf]);
  const tail = old("data", [u(1), Buffer.of(127)]);
  old("file-index", [u(1), u(1), u(1), u(1), binary("00" + tail)], [tail]);
  const split = core.cid(frame("data", [u(16385), values.get("split-data").content], { ns: retired }));
  old("flat-file", [u(16385), u(1), u(16385), binary("00" + split)], [split]);
  return rows;
}
