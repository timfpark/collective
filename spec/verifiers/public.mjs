import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";

export const objectBounds = {
  max_raw_bytes: 4_194_304,
  max_links: 4_096,
  max_leaf_entity_bytes: 4_194_298,
};
export const historyBounds = {
  max_parents: 16,
  max_message_bytes: 4_096,
  max_entries: 1_024,
};

export class VerificationError extends Error {
  constructor(step, code, details, fault = step === 1 ? "Unverifiable" : "PostCid") {
    super(`Step ${step} (${fault}): ${code}`);
    this.problem = { step, fault, code, ...details };
  }
}

function malformed(step) {
  throw new VerificationError(step, "MalformedEncoding");
}

function octet(value) {
  return value.toString(16).padStart(2, "0");
}

// Unfamiliar non-draft identifiers can still be framed inside a CID.
export function recognized(step, value, expected) {
  const id = octet(value);
  if (id === expected) return true;
  if (value === 0 || value === 0xff) malformed(step);
  if (value >= 0x80) throw new VerificationError(step, "DraftNotAllowed", { id });
  return false;
}

export class Input {
  constructor(raw, step, ids) {
    this.raw = raw;
    this.offset = 0;
    this.step = step;
    this.ids = ids;
  }

  take(length) {
    if (length > this.raw.length - this.offset) malformed(this.step);
    const start = this.offset;
    this.offset += length;
    return this.raw.subarray(start, this.offset);
  }

  byte() {
    return this.take(1)[0];
  }

  end() {
    if (this.offset !== this.raw.length) malformed(this.step);
  }

  uvarint() {
    let value = 0n;
    for (let i = 0; ; i++) {
      const b = this.byte();
      if ((i === 9 && b !== 1) || (i > 0 && b === 0)) malformed(this.step);
      value |= BigInt(b & 0x7f) << BigInt(7 * i);
      if (b < 0x80) return value;
    }
  }

  count(minBytes, limit, field) {
    const n = this.uvarint();
    if (limit !== undefined && n > limit) {
      if (!field) malformed(this.step);
      const actual = n <= Number.MAX_SAFE_INTEGER ? Number(n) : n;
      throw new VerificationError(this.step, "BoundsExceeded", { field, actual, limit });
    }
    if (n * BigInt(minBytes) > this.raw.length - this.offset) malformed(this.step);
    return Number(n);
  }

  cid(expectedVersion = this.ids.CID) {
    const start = this.offset;
    const [version, hash, length] = this.take(3);
    recognized(this.step, version, expectedVersion);
    const sha256 = recognized(this.step, hash, this.ids.SHA256);
    if (!length || (sha256 && length !== 32)) malformed(this.step);
    this.take(length);
    return this.raw.toString("hex", start, this.offset);
  }

  taggedCid() {
    const tag = this.byte();
    if (tag === 1) throw new VerificationError(this.step, "KeyInPlaintext");
    if (tag !== 0) malformed(this.step);
    return this.cid();
  }

  taggedList(limit, field) {
    const length = this.count(5, limit, field);
    return Array.from({ length }, () => this.taggedCid());
  }

  text(limit, field) {
    const bytes = this.take(this.count(1, limit, field));
    const text = bytes.toString("utf8");
    // Buffer replaces invalid sequences. Accept only a lossless UTF-8 decoding.
    if (!Buffer.from(text).equals(bytes)) malformed(this.step);
    return text;
  }

  schema() {
    const uuid = this.take(16);
    if ((uuid[6] >> 4) !== 4 || (uuid[8] >> 6) !== 2) malformed(this.step);
    const namespace_uuid = uuid.toString("hex");
    const type = this.take(this.count(1, 64)).toString("latin1");
    if (!/^[a-z][a-z0-9-]*$/.test(type)) malformed(this.step);
    const version = this.uvarint().toString();
    if (version === "0") malformed(this.step);
    return { namespace_uuid, type, version };
  }
}

function readFields(input, schema) {
  switch (schema) {
    case "leaf":
    case "widest":
      return { schema };
    case "text":
      return { schema, text: input.text() };
    case "branch":
      return { schema, mention: input.cid(), required_refs: input.taggedList() };
    case "commit": {
      const data_root = input.taggedCid();
      const parents = input.taggedList(historyBounds.max_parents, "CommitParents");
      if (input.byte() !== 0) malformed(6);
      const message = input.text(historyBounds.max_message_bytes, "CommitMessageBytes");
      if (input.byte() !== 0) malformed(6);
      if (new Set(parents).size !== parents.length || parents.includes(data_root)) malformed(6);
      return { schema, data_root, parents, committed_at: null, message, author: null };
    }
    case "history-index": {
      const entries = input.taggedList(historyBounds.max_entries, "HistoryIndexEntries");
      if (!entries.length) malformed(6);
      const flag = input.byte();
      if (flag > 1) malformed(6);
      const prev_index = flag ? input.taggedCid() : null;
      if (new Set(entries).size !== entries.length || entries.includes(prev_index)) malformed(6);
      return { schema, entries, prev_index };
    }
    default:
      throw new Error(`No decoder for ${schema}`);
  }
}

// Lowercase hex has the same lexicographic order as the complete binary CIDs.
export function requiredLinks(entity) {
  switch (entity.schema) {
    case "leaf":
    case "widest":
    case "text":
      return [];
    case "branch":
      return [...new Set(entity.required_refs)].sort();
    case "commit":
      return [entity.data_root];
    case "history-index":
      return entity.entries.concat(entity.prev_index ?? []).sort();
    default:
      throw new Error(`No link projection for ${entity.schema}`);
  }
}

export function checkLinks(links, children) {
  const required = new Set(children);
  const visible = new Set(links);
  const missing = [...required.difference(visible)];
  const extra = [...visible.difference(required)];
  if (missing.length || extra.length) {
    throw new VerificationError(6, "LinkMismatch", { missing, extra });
  }
}

export class PublicReader {
  constructor(object, history) {
    for (const table of [object, history]) {
      assert.equal(table.status, "frozen");
      assert.equal(table.table_version, 1);
    }
    assert.equal(history.object_bindings, "../public-object-v1/bindings.json");
    // Pin the published registries and core identities independently of the fixtures.
    assert.deepEqual(object.identifiers, {
      CID: "01", SHA256: "01", ENVELOPE: "01", CODEC: "01", NAMESPACED: "01",
    });
    assert.equal(history.namespace_uuid, "3d0aa31731d645938a6e55780bbe254b");
    assert.deepEqual(history.schemas, {
      commit: { type: "commit", version: "1" },
      "history-index": { type: "history-index", version: "1" },
    });
    this.ids = { ...object.identifiers };
    this.schemas = new Map();
    this.decoders = new Map();
    for (const { namespace_uuid, schemas } of [object, history]) {
      for (const [name, { type, version }] of Object.entries(schemas)) {
        assert.match(version, /^[1-9][0-9]*$/);
        const key = `${namespace_uuid}:${type}:${version}`;
        assert(!this.decoders.has(key) && !this.schemas.has(name), `Conflicting schema: ${key}`);
        this.decoders.set(key, name);
        this.schemas.set(name, { namespace_uuid, type, version });
      }
    }
    assert.deepEqual([...this.schemas.keys()].sort(), [
      "branch", "commit", "history-index", "leaf", "text", "widest",
    ]);
  }

  standalone(kind, raw) {
    if (kind === "text_cid") {
      if (raw.length < 8 || raw.length > 516 || raw.length % 2) malformed(1);
      const text = raw.toString("latin1");
      if (/[^0-9a-f]/.test(text)) malformed(1);
      raw = Buffer.from(text, "hex");
    }
    const input = new Input(raw, kind === "reference" ? 6 : 1, this.ids);
    const cid = kind === "reference" ? input.taggedCid() : input.cid();
    input.end();
    return cid;
  }

  cid(raw) {
    return this.ids.CID + this.ids.SHA256 + "20" + createHash("sha256").update(raw).digest("hex");
  }

  verify(cid, raw, source = "Peer") {
    this.standalone("text_cid", Buffer.from(cid));
    if (cid.slice(0, 2) !== this.ids.CID) {
      throw new VerificationError(1, "UnsupportedCidVersion", { id: cid.slice(0, 2) });
    }
    if (cid.slice(2, 4) !== this.ids.SHA256) {
      throw new VerificationError(1, "UnsupportedHashAlgorithm", { id: cid.slice(2, 4) });
    }
    if (source === "Local" && raw === undefined) {
      throw new VerificationError(1, "UnavailableLocally", { cid }, source);
    }
    const limit = objectBounds.max_raw_bytes;
    if (raw.length > limit) {
      throw new VerificationError(1, "RawObjectTooLarge", { actual: raw.length, limit }, source);
    }
    const computed_cid = this.cid(raw);
    if (computed_cid !== cid) {
      const code = source === "Peer" ? "CidMismatch" : "CorruptLocalData";
      throw new VerificationError(1, code, { computed_cid }, source);
    }

    const input = new Input(raw, 2, this.ids);
    const version = input.byte();
    if (!recognized(2, version, this.ids.ENVELOPE)) {
      throw new VerificationError(2, "UnknownEnvelopeVersion", { id: octet(version) });
    }
    const count = input.count(4, objectBounds.max_links, "LinkCount");
    const links = [];
    for (let index = 0; index < count; index++) {
      const child = input.cid();
      if (index && child <= links[index - 1]) {
        const kind = child === links[index - 1] ? "Duplicate" : "Unsorted";
        throw new VerificationError(2, "UnsortedOrDuplicateLinks", { index, kind });
      }
      links.push(child);
    }
    return { cid, raw, links, envelopeLength: input.offset };
  }

  entity({ raw, envelopeLength }, { keyed, output_limit } = {}) {
    const input = new Input(raw.subarray(envelopeLength), 3, this.ids);
    const header = input.take(4);
    const stages = ["PayloadCodecVersion", "Serialization", "Compression", "Encryption"];
    const expected = [this.ids.CODEC, this.ids.NAMESPACED, "00", "00"];
    for (const [i, value] of header.entries()) {
      if (!recognized(3, value, expected[i])) {
        throw new VerificationError(3, "UnsupportedCodec", { stage: stages[i], id: octet(value) });
      }
    }
    if (keyed) throw new VerificationError(4, "ReferenceCodecMismatch");
    const actual = input.raw.length - header.length;
    const limit = objectBounds.max_raw_bytes - envelopeLength - header.length;
    if (actual > limit) {
      throw new VerificationError(5, "BoundsExceeded", { field: "DecompressedBytes", actual, limit });
    }
    if (output_limit !== undefined && actual > output_limit) {
      throw new VerificationError(5, "ResourceLimit", { actual, limit: output_limit });
    }

    input.step = 6;
    const schema = input.schema();
    return { schema, fields: input.raw.subarray(input.offset) };
  }

  prefix(envelope, options = {}) {
    const { cid, links } = envelope;
    const { schema: { namespace_uuid, type, version }, fields } = this.entity(envelope, options);
    const { supported } = options;
    const schema = this.decoders.get(`${namespace_uuid}:${type}:${version}`);
    if (!schema || (supported && !supported.has(schema))) {
      throw new VerificationError(6, "UnsupportedSchema", { cid, namespace_uuid, type, version });
    }
    return { schema, links, fields };
  }

  decode({ schema, links, fields }, role) {
    const input = new Input(fields, 6, this.ids);
    const entity = readFields(input, schema);
    input.end();
    checkLinks(links, requiredLinks(entity));
    if (role && role !== schema) throw new VerificationError(6, "WrongEntityType");
    return entity;
  }
}
