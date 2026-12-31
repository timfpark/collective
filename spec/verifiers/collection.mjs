import { strict as assert } from "node:assert";
import { createHash } from "node:crypto";
import { Input, VerificationError, checkLinks, objectBounds, recognized } from "./public.mjs";

export const collectionBounds = {
  max_governance_keys: 64,
  max_publisher_keys: 64,
  max_public_key_bytes: 4_096,
  max_signature_bytes: 8_192,
  max_policy_chain_len: 1_024,
  max_endorsement_bytes: 65_536,
  max_signed_head_bytes: 65_536,
};

const magic = Buffer.from("\0COLCOLL");
const history = new Set(["commit", "history-index"]);
const policyGaps = new Set(["UnsupportedFormat", "UnsupportedSchema", "DraftNotAllowed", "MissingPolicy"]);

export function reject(step, code, details) {
  let fault = "Protocol";
  if (["RawObjectTooLarge", "CidMismatch", "GenesisBindingMismatch"].includes(code)) fault = "Peer";
  else if (code === "ResourceLimit") fault = "Local";
  else if (code === "MissingHead" || code === "MissingTarget") fault = "Gap";
  else if (step === "target") fault = "PostCid";
  else if (policyGaps.has(code)) fault = "PolicyGap";
  throw new VerificationError(step, code, details, fault);
}

// Public v1 framing is shared. Only the collection layer knows whether a
// mismatch violates an authenticated pin or is an unsupported format.
function read(step, operation) {
  try {
    return operation();
  } catch (error) {
    if (!(error instanceof VerificationError) || error.problem.step === step) throw error;
    const { code, stage, namespace_uuid, type, version, missing, extra } = error.problem;
    if (code === "UnsupportedSchema") reject(step, code, { actual: { namespace_uuid, type, version } });
    if (code === "LinkMismatch") reject(step, code, { missing, extra });
    if (step !== "target" && [
      "UnknownEnvelopeVersion", "UnsupportedCodec", "UnsupportedCidVersion", "UnsupportedHashAlgorithm",
    ].includes(code)) {
      const pinned = step === "policy" && stage !== "Serialization";
      reject(step, pinned ? "NonCanonicalFormat" : "UnsupportedFormat");
    }
    reject(step, code);
  }
}

function hash(domain, bytes) {
  return createHash("sha256").update(domain + "\0").update(bytes).digest("hex");
}

export function be64(n) {
  const bytes = Buffer.alloc(8);
  bytes.writeBigUInt64BE(BigInt(n));
  return bytes;
}

export function governanceInput({ collection_id, policy_seq, policy_cid }) {
  return Buffer.concat([
    Buffer.from("collective.policy.v1\0"), Buffer.from(collection_id.slice(4), "hex"),
    be64(policy_seq), Buffer.from(policy_cid, "hex"),
  ]);
}

function sameSchema(a, b) {
  return a.namespace_uuid === b.namespace_uuid && a.type === b.type && a.version === b.version;
}

class RecordInput extends Input {
  constructor(raw, kind, ids) {
    super(raw, "framing", ids);
    this.kind = kind;
  }

  invalid(code = "MalformedEncoding") {
    reject(this.kind, code);
  }

  positive() {
    const n = this.uvarint();
    if (!n) this.invalid();
    return n.toString();
  }

  optional(parse) {
    const flag = this.byte();
    if (flag > 1) this.invalid();
    return flag ? parse() : null;
  }

  identifier(version = this.ids.CID) {
    const id = this.cid(version);
    if (!id.startsWith(version + this.ids.SHA256)) this.invalid("UnsupportedFormat");
    return id;
  }

  collection() {
    return "col-" + this.identifier(this.ids.COLLECTION);
  }

  previousHash() {
    const start = this.offset;
    const [algorithm, length] = this.take(2);
    const known = recognized(this.step, algorithm, this.ids.SHA256);
    if (!length || (known && length !== 32)) this.invalid();
    this.take(length);
    return this.raw.toString("hex", start, this.offset);
  }

  linkage(epoch) {
    if (epoch !== "0") {
      return { collection_id: this.collection(), prev_policy_cid: this.taggedCid() };
    }
    const genesis_salt = this.take(32).toString("hex");
    const format = this.take(2);
    if (!recognized(this.step, format[0], this.ids.CID)) this.invalid("UnsupportedFormat");
    if (!recognized(this.step, format[1], this.ids.SHA256)) this.invalid("NonCanonicalFormat");
    return { genesis_salt, genesis_cid_format: format.toString("hex") };
  }

  schedule() {
    const ids = this.take(5);
    // Unknown non-draft slots are legal until the next epoch is requested.
    for (const id of ids) recognized(this.step, id);
    return { ids: ids.toString("hex"), ...this.schema() };
  }

  octets(exact, limit) {
    const size = this.uvarint();
    if (!size || (exact !== null && size !== BigInt(exact))) this.invalid();
    if (size > limit) this.invalid("BoundsExceeded");
    return this.take(Number(size)).toString("hex");
  }

  entries(limit, threshold) {
    const signed = threshold === undefined;
    const count = this.uvarint();
    if (count > limit) this.invalid("BoundsExceeded");
    if (!signed && (!threshold || threshold > count)) this.invalid("InvalidThreshold");
    if (!count || count > this.raw.length - this.offset) this.invalid();
    const entries = [];
    let previous;
    for (let i = 0; i < count; i++) {
      const known = recognized(this.step, this.byte(), this.ids.ED25519);
      const key = this.octets(known ? 32 : null, collectionBounds.max_public_key_bytes);
      // Supported keys have identical algorithm and length prefixes.
      if (known && previous && key <= previous) this.invalid("UnsortedOrDuplicateKeys");
      previous = key;
      if (signed) {
        const signature = this.octets(known ? 64 : null, collectionBounds.max_signature_bytes);
        entries.push({ key, signature });
      } else {
        entries.push(key);
      }
      if (!known) this.invalid("UnsupportedFormat");
    }
    return entries;
  }

  quorum(limit) {
    const threshold = this.uvarint();
    const keys = this.entries(limit, threshold);
    return { threshold: Number(threshold), keys };
  }

  headFields(start) {
    const seq = this.positive();
    const publication_number = this.positive();
    const target_cid = this.identifier();
    const prev_head_hash = this.optional(() => this.previousHash());
    const history_index = this.optional(() => this.identifier());
    const time = () => this.take(8).readBigUInt64BE().toString();
    const issued_at = this.optional(time);
    const valid_until = this.optional(time);
    if (valid_until !== null && (issued_at === null || BigInt(valid_until) < BigInt(issued_at))) {
      this.invalid();
    }
    const body = this.raw.subarray(start, this.offset);
    return {
      seq, publication_number, target_cid, prev_head_hash, history_index, issued_at, valid_until,
      body_hex: body.toString("hex"),
      head_hash: this.ids.SHA256 + "20" + hash("collective-head-hash-v1", body),
      transcript_hex: Buffer.concat([Buffer.from("collective.head.v1\0"), body]).toString("hex"),
    };
  }
}

export class CollectionReader {
  constructor(objects, table) {
    assert.deepEqual(table, {
      table_version: 1, status: "frozen",
      object_bindings: "../public-object-v1/bindings.json",
      history_bindings: "../public-history-v1/bindings.json",
      symbols: {
        COLLECTION: "21", ENDORSEMENT: "22", HEAD: "23", ENDORSEMENT_V1: "24",
        HEAD_V1: "25", ED25519: "26", POLICY_NS: "201f811e3ef04b3ca1527ac473540c0c",
      },
      schemas: { "policy-record": { type: "policy-record", version: "1" } },
    });
    this.objects = objects;
    this.ids = { ...objects.ids, ...table.symbols };
    this.schema = { namespace_uuid: this.ids.POLICY_NS, ...table.schemas["policy-record"] };
    const { CID, SHA256, ENVELOPE, CODEC, NAMESPACED } = this.ids;
    this.cidFormat = CID + SHA256;
    this.pin = this.cidFormat + ENVELOPE + CODEC + NAMESPACED;
  }

  identifier(kind, raw) {
    return read(kind, () => {
      if (kind === "collection_text") {
        if (raw.length !== 74 || !/^col-[0-9a-f]{70}$/.test(raw.toString("latin1"))) {
          reject(kind, "MalformedEncoding");
        }
        raw = Buffer.from(raw.toString("latin1", 4), "hex");
      }
      const input = new RecordInput(raw, kind, this.ids);
      const collection_id = input.collection();
      input.end();
      return { collection_id };
    });
  }

  collectionId(raw) {
    if (raw.length > objectBounds.max_raw_bytes) reject("genesis", "RawObjectTooLarge");
    return "col-" + this.ids.COLLECTION + this.ids.SHA256 + "20" + hash("collective-collection-id-v1", raw);
  }

  checkPin({ ids, ...actual }) {
    if (ids !== this.pin) reject("pin", "UnsupportedFormat");
    if (!sameSchema(actual, this.schema)) reject("pin", "UnsupportedSchema", { actual });
  }

  policy(kind, raw, expected) {
    return read(kind, () => {
      let cid = expected.cid;
      let collection_id;
      if (kind === "genesis") {
        const id = this.identifier("collection_text", Buffer.from(expected.collection_id));
        collection_id = this.collectionId(raw);
        if (collection_id !== id.collection_id) reject(kind, "GenesisBindingMismatch");
        cid = this.objects.cid(raw);
      }
      const envelope = this.objects.verify(cid, raw);
      const { schema: actual, fields } = this.objects.entity(envelope);
      if (!sameSchema(actual, this.schema)) {
        if (kind === "genesis") reject(kind, "UnsupportedSchema", { actual });
        reject(kind, "NonCanonicalSchema", { expected: this.schema, actual });
      }
      const input = new RecordInput(fields, kind, this.ids);
      const policy_seq = input.uvarint().toString();
      const linkage = input.linkage(policy_seq);
      const next_policy_format = input.schedule();
      const governance = input.quorum(collectionBounds.max_governance_keys);
      const publishers = input.quorum(collectionBounds.max_publisher_keys);
      const min_head_seq = input.positive();
      input.end();

      const { links } = envelope;
      checkLinks(links, linkage.prev_policy_cid ? [linkage.prev_policy_cid] : []);
      return {
        cid, links, collection_id, policy_seq, ...linkage, next_policy_format,
        governance, publishers, min_head_seq,
      };
    });
  }

  detached(kind, raw) {
    const head = kind === "head";
    const limit = head ? collectionBounds.max_signed_head_bytes : collectionBounds.max_endorsement_bytes;
    if (raw.length > limit) reject(kind, "BoundsExceeded");
    return read(kind, () => {
      const input = new RecordInput(raw, kind, this.ids);
      if (!input.take(magic.length).equals(magic)) input.invalid();
      const tag = input.byte();
      const { HEAD, ENDORSEMENT, HEAD_V1, ENDORSEMENT_V1 } = this.ids;
      if (tag === parseInt(head ? ENDORSEMENT : HEAD, 16)) input.invalid("UnexpectedRecordKind");
      if (!recognized(input.step, tag, head ? HEAD : ENDORSEMENT)) input.invalid("UnsupportedFormat");
      const start = input.offset;
      if (!recognized(input.step, input.byte(), head ? HEAD_V1 : ENDORSEMENT_V1)) {
        input.invalid("UnsupportedFormat");
      }
      const collection_id = input.collection();
      const policy_seq = head ? input.uvarint().toString() : input.positive();
      const policy_cid = input.cid();
      const authority = { collection_id, policy_seq, policy_cid };
      const signed = head ? input.headFields(start) : {
        transcript_hex: governanceInput(authority).toString("hex"),
      };
      const countLimit = head ? collectionBounds.max_publisher_keys : collectionBounds.max_governance_keys;
      const signatures = input.entries(countLimit);
      input.end();
      return { ...authority, ...signed, signatures };
    });
  }

  checkPreviousHash({ prev_head_hash }) {
    if (prev_head_hash !== null && !prev_head_hash.startsWith(this.ids.SHA256)) {
      reject("head", "NonCanonicalFormat");
    }
  }

  target(cid, raw) {
    if (!raw) reject("target", "MissingTarget");
    return read("target", () => {
      const envelope = this.objects.verify(cid, raw);
      const prefix = this.objects.prefix(envelope, { supported: history });
      const commit = this.objects.decode(prefix, "commit");
      if (!commit.data_root.startsWith(this.cidFormat)) reject("target", "UnsupportedFormat");
      return commit;
    });
  }
}
