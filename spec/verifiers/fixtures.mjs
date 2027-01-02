import { strict as assert } from "node:assert";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { objectBounds, requiredLinks } from "./public.mjs";

const standalone = new Set(["cid", "text_cid", "reference"]);

export function loadExamples(format, bounds, status, groups) {
  const dir = join(import.meta.dirname, "../vectors", format);
  const manifest = JSON.parse(readFileSync(join(dir, "manifest.json"), "utf8"));
  assert.equal(manifest.format, format);
  assert.equal(manifest.status, status);
  assert.equal(manifest.bindings, "bindings.json");
  assert.equal(manifest.table_version, 1);
  assert.deepEqual(manifest.bounds, bounds);

  const cases = [];
  for (const group of groups) {
    const rows = manifest[group];
    assert(rows.length > 0, `Empty ${format}/${group}`);
    const files = readdirSync(join(dir, group)).filter(name => name.endsWith(".bin"));
    assert.deepEqual(files.sort(), rows.map(row => `${row.id}.bin`).sort());
    for (const row of rows) {
      assert.equal(row.file, `${group}/${row.id}.bin`);
      assert.equal("expected_error" in row, group === "malformed", row.file);
      const raw = readFileSync(join(dir, row.file));
      cases.push({ group, row, raw });
    }
  }
  return { dir, manifest, cases };
}

export function loadSuite(format, bounds) {
  const { manifest, cases } = loadExamples(format, bounds, "frozen", ["valid", "boundary", "malformed"]);
  const names = new Map();
  const objects = new Map();
  for (const { group, row, raw } of cases) {
    if (group !== "malformed") {
      assert(!names.has(row.id), `Duplicate example: ${row.id}`);
      names.set(row.id, row.cid);
      if (!standalone.has(row.kind)) objects.set(row.cid, raw);
    }
  }
  function cid(name) {
    assert(names.has(name), `Unknown example: ${name}`);
    return names.get(name);
  }
  return { format, cases, cid, objects, walks: manifest.walks };
}

function expand(parts) {
  return parts.flatMap(part => {
    if (typeof part === "string") return part;
    const { count, prefix, repeat } = part;
    assert(Number.isSafeInteger(count) && count >= 0);
    if (repeat !== undefined) {
      assert(repeat.length * count <= 2 * (objectBounds.max_raw_bytes + 1));
      return repeat.repeat(count);
    }
    assert(typeof prefix === "string" && count <= 65_536);
    return Array.from({ length: count }, (_, i) => prefix + i.toString(16).padStart(4, "0"));
  });
}

export function expandHex(hex) {
  return typeof hex === "string" ? hex : expand(hex).join("");
}

export function checkHex(bytes, hex, field) {
  assert(bytes.toString("hex") === expandHex(hex), `${field} disagrees with the binary fixture`);
}

export function readCase(reader, row, raw) {
  const { kind, cid, keyed, output_limit } = row;
  if (standalone.has(kind)) return reader.standalone(kind, raw);
  assert(["object", "commit", "history-index"].includes(kind), `Unknown operation: ${kind}`);
  const envelope = reader.verify(cid, raw);
  assert.equal(envelope.raw, raw);
  assert.deepEqual(envelope.links, expand(row.links));
  const prefix = reader.prefix(envelope, { keyed, output_limit });
  if (row.fields_hex !== undefined) checkHex(prefix.fields, row.fields_hex, "fields_hex");
  return reader.decode(prefix, kind === "object" ? undefined : kind);
}

function logicalFields(row) {
  const {
    id, kind, file, raw_hex, cid, links, fields_hex, keyed, output_limit, repeat = 1, ...entity
  } = row;
  if (kind !== "object") entity.schema = kind;
  for (const field of ["required_refs", "parents", "entries"]) {
    if (field in entity) entity[field] = expand(entity[field]);
  }
  for (const field of ["text", "message"]) {
    if (field in entity) {
      assert(Number.isSafeInteger(repeat) && repeat >= 0 && repeat <= objectBounds.max_raw_bytes);
      entity[field] = entity[field].repeat(repeat);
    }
  }
  return entity;
}

// Encode checked logical values only. Neither the visible links nor any hex
// chunk from the example is an input to this reconstruction.
export function u(value) {
  let n = BigInt(value);
  assert(n >= 0n && n < (1n << 64n));
  const bytes = [];
  do {
    const group = Number(n & 0x7fn);
    n >>= 7n;
    bytes.push(n ? group | 0x80 : group);
  } while (n);
  return Buffer.from(bytes);
}

export function binary(hex) {
  return Buffer.from(hex, "hex");
}

export function text(value) {
  const bytes = Buffer.from(value);
  return Buffer.concat([u(bytes.length), bytes]);
}

function tagged(cid) {
  return binary("00" + cid);
}

function list(cids) {
  return [u(cids.length), ...cids.map(tagged)];
}

function fields(entity) {
  switch (entity.schema) {
    case "leaf":
    case "widest":
      return [];
    case "text":
      return [text(entity.text)];
    case "branch":
      return [binary(entity.mention), ...list(entity.required_refs)];
    case "commit":
      return [
        tagged(entity.data_root), ...list(entity.parents),
        binary("00"), text(entity.message), binary("00"),
      ];
    case "history-index":
      return [
        ...list(entity.entries),
        entity.prev_index === null ? binary("00") : binary("0100" + entity.prev_index),
      ];
    default:
      throw new Error(`No encoder for ${entity.schema}`);
  }
}

function encode(reader, entity) {
  const { ENVELOPE, CODEC, NAMESPACED } = reader.ids;
  const { namespace_uuid, type, version } = reader.schemas.get(entity.schema);
  const links = requiredLinks(entity);
  return Buffer.concat([
    binary(ENVELOPE), u(links.length), ...links.map(binary),
    binary(CODEC + NAMESPACED + "0000"),
    binary(namespace_uuid), text(type), u(version), ...fields(entity),
  ]);
}

export function checkRoundTrip(reader, row, raw, decoded) {
  if (typeof decoded === "string") {
    assert.equal(decoded, row.cid);
    const wire = row.kind === "text_cid" ? Buffer.from(decoded) :
      row.kind === "reference" ? tagged(decoded) : binary(decoded);
    assert(wire.equals(raw), "standalone encoding differs");
    return;
  }
  const expected = logicalFields(row);
  assert.deepEqual(decoded, expected);
  assert(encode(reader, expected).equals(raw), "logical inputs encode differently");
  assert(encode(reader, decoded).equals(raw), "decoded value re-encodes differently");
}
