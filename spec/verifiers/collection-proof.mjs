import { collectionBounds, reject } from "./collection.mjs";
import { validPublicKey, verifySignature } from "./ed25519.mjs";

const maxU64 = (1n << 64n) - 1n;

export function checkKeys(step, policy, predecessors = []) {
  const governors = new Set(policy.governance.keys);
  const publishers = new Set(policy.publishers.keys);
  for (const key of [...governors, ...publishers]) {
    if (!validPublicKey(Buffer.from(key, "hex"))) reject(step, "InvalidPublicKey");
  }
  if (!governors.isDisjointFrom(publishers)) reject(step, "RoleReuse");
  for (const earlier of predecessors) {
    if (earlier.governance.keys.some(key => publishers.has(key)) ||
        earlier.publishers.keys.some(key => governors.has(key))) reject(step, "RoleReuse");
  }
}

function authorize(step, record, quorum) {
  const input = Buffer.from(record.transcript_hex, "hex");
  for (const { key, signature } of record.signatures) {
    if (!quorum.keys.includes(key)) reject(step, "UnauthorizedSigner");
    if (!verifySignature(Buffer.from(key, "hex"), input, Buffer.from(signature, "hex"))) {
      reject(step, "InvalidSignature");
    }
  }
  if (record.signatures.length < quorum.threshold) reject(step, "InsufficientQuorum");
}

function ordered(map) {
  return new Map([...map.keys()].sort().map(key => [key, map.get(key)]));
}

// Only complete, separately authorized quorums reach this union. A replay
// can add the first signer common to two otherwise disjoint candidates.
function retain(groups, slot, body, signatures, quorum) {
  const candidates = groups.get(slot)?.candidates ?? new Map();
  if (!candidates.has(body) && candidates.size >= Math.floor(quorum.keys.length / quorum.threshold) + 1) {
    reject("order", "ResourceLimit");
  }
  const votes = candidates.get(body) ?? new Map();
  for (const { key, signature } of signatures) {
    if (!votes.has(key) || signature < votes.get(key)) votes.set(key, signature);
  }
  candidates.set(body, ordered(votes));
  const group = { candidates: ordered(candidates), overlaps: new Set() };
  const seen = new Set();
  for (const signers of group.candidates.values()) {
    for (const key of signers.keys()) {
      if (seen.has(key)) group.overlaps.add(key);
      seen.add(key);
    }
  }
  groups.set(slot, group);
  return group;
}

function compare([epoch, seq], [otherEpoch, otherSeq]) {
  return BigInt(epoch) - BigInt(otherEpoch) || BigInt(seq) - BigInt(otherSeq);
}

export class CollectionProof {
  policies = [];
  policyEvidence = new Map();
  headEvidence = new Map();
  governanceFrozen = false;
  frozenEpochs = new Set();
  pendingAudits = new Map();
  floor = null;
  path = [];

  constructor(reader, collectionId, raw, byteBudget = 64 * 1024 * 1024) {
    this.reader = reader;
    this.remaining = byteBudget;
    if (!raw) reject("chain", "MissingPolicy");
    this.charge("genesis", raw);
    const genesis = reader.policy("genesis", raw, { collection_id: collectionId });
    checkKeys("genesis", genesis);
    if (genesis.policy_seq !== "0") reject("genesis", "PolicySequenceMismatch");
    this.policies.push(genesis);
  }

  charge(step, raw) {
    if (raw.length > this.remaining) reject(step, "ResourceLimit");
    this.remaining -= raw.length;
  }

  get epoch() {
    return this.policies.at(-1).policy_seq;
  }

  get proven() {
    return this.path.at(-1) ?? null;
  }

  install(epoch, certificate, raw) {
    if (BigInt(epoch) >= collectionBounds.max_policy_chain_len) reject("chain", "BoundsExceeded");
    const previous = this.policies[Number(epoch) - 1];
    if (!previous) reject("chain", "MissingPolicy");
    this.reader.checkPin(previous.next_policy_format);
    if (!certificate) reject("chain", "MissingPolicy");
    this.charge("endorsement", certificate);
    const endorsement = this.reader.detached("endorsement", certificate);
    if (endorsement.collection_id !== previous.collection_id) reject("endorsement", "CollectionIdMismatch");
    if (endorsement.policy_seq !== epoch) reject("endorsement", "PolicySequenceMismatch");
    if (!endorsement.policy_cid.startsWith(this.reader.cidFormat)) reject("endorsement", "NonCanonicalFormat");

    if (!raw) reject("chain", "MissingPolicy");
    this.charge("policy", raw);
    const policy = this.reader.policy("policy", raw, { cid: endorsement.policy_cid });
    checkKeys("policy", policy, this.policies.slice(0, Number(epoch)));
    if (policy.policy_seq !== epoch) reject("policy", "PolicySequenceMismatch");
    if (policy.collection_id !== previous.collection_id) reject("policy", "CollectionIdMismatch");
    if (policy.prev_policy_cid !== previous.cid) reject("policy", "PrevPolicyCidMismatch");
    authorize("governance", endorsement, previous.governance);

    const advance = BigInt(epoch) > BigInt(this.epoch);
    if (advance && this.governanceFrozen) reject("order", "GovernanceFrozen");
    const group = retain(this.policyEvidence, epoch, policy.cid, endorsement.signatures, previous.governance);
    if (group.candidates.size > 1) {
      this.governanceFrozen = true;
      return group.overlaps.size ? "PolicyEquivocationProof" : "GovernanceForkConflict";
    }
    if (advance) {
      this.policies.push(policy);
      return "Advance";
    }
    if (epoch !== this.epoch) reject("order", "PolicyRollback");
    return "Replay";
  }

  update(raw, commit, { historical = false, minimum, now = "0" } = {}) {
    if (this.governanceFrozen) reject("order", "GovernanceFrozen");
    if (!raw) reject("continuity", "MissingHead");
    this.charge("head", raw);
    const head = this.reader.detached("head", raw);
    const epoch = head.policy_seq;
    if (head.collection_id !== this.policies[0].collection_id) reject("head", "CollectionIdMismatch");
    if (!historical && BigInt(epoch) < BigInt(this.epoch)) reject("head", "HeadRollback");
    const policy = this.policies[epoch];
    if (!policy) reject("head", "MissingPolicy");
    if (!head.policy_cid.startsWith(this.reader.cidFormat)) reject("head", "NonCanonicalFormat");
    if (head.policy_cid !== policy.cid) reject("head", "PolicyCidMismatch");
    this.reader.checkPreviousHash(head);
    if (BigInt(head.seq) < BigInt(policy.min_head_seq)) reject("head", "HeadSeqBelowPolicyMin");
    authorize("publisher", head, policy.publishers);

    const position = [epoch, head.seq];
    const order = this.floor ? compare(position, this.floor) : 1n;
    if (historical) {
      if (!this.floor || order > 0n) reject("order", "MissingHead");
    } else {
      if ((minimum && compare(position, minimum) < 0n) || order < 0n) {
        reject("order", "HeadRollback");
      }
      if (order > 0n && this.frozenEpochs.has(epoch)) reject("order", "EpochFrozen");
    }

    const slot = position.join(":");
    const group = retain(this.headEvidence, slot, head.body_hex, head.signatures, policy.publishers);
    if (group.candidates.size > 1) {
      // Equivocation invalidates only proofs that depended on this position,
      // preserving an independent later-epoch recovery. Disjoint conflicts
      // require a full audit even on supersession.
      const index = group.overlaps.size
        ? this.path.findIndex(h => h.policy_seq === epoch && h.seq === head.seq)
        : this.path.findIndex(h => compare([h.policy_seq, h.seq], position) >= 0n);
      if (index !== -1) this.path.splice(index);
      if (group.overlaps.size) {
        this.pendingAudits.delete(slot);
        this.frozenEpochs.add(epoch);
        return "EquivocationProof";
      }
      this.pendingAudits.set(slot, position);
      return "ConcurrentHeadConflict";
    }

    // Authentication raises the rollback floor even if the proof below fails.
    if (!historical && order > 0n) this.floor = position;
    for (const pending of this.pendingAudits.values()) {
      if (compare(pending, position) < 0n) reject("order", "AuditRequired");
    }
    const needsProof = !this.proven || compare([this.proven.policy_seq, this.proven.seq], position) < 0n;
    const refresh = head.target_cid === this.proven?.target_cid;
    if (needsProof) this.extend(head, policy, commit, refresh);
    if (historical) return "Historical";
    if (head.valid_until !== null && BigInt(now) > BigInt(head.valid_until)) return "Stale";
    if (order === 0n) return "Replay";
    return refresh ? "Refresh" : "Advance";
  }

  extend(head, policy, commit, refresh) {
    const previous = this.proven;
    const sameEpoch = previous?.policy_seq === head.policy_seq;
    const seq = sameEpoch ? BigInt(previous.seq) + 1n : BigInt(policy.min_head_seq);
    if (BigInt(head.seq) !== seq) reject("continuity", "MissingHead");
    if (head.prev_head_hash !== (previous?.head_hash ?? null)) {
      if (head.prev_head_hash !== null && !sameEpoch) {
        if (!previous) reject("continuity", "MissingHead");
        if (BigInt(head.policy_seq) > BigInt(previous.policy_seq)) {
          const next = this.headEvidence.get(`${previous.policy_seq}:${BigInt(previous.seq) + 1n}`);
          if (BigInt(previous.seq) < maxU64 && !(next?.candidates.size > 1)) {
            reject("continuity", "MissingHead");
          }
          for (let e = Number(previous.policy_seq) + 1; e < Number(head.policy_seq); e++) {
            const start = this.headEvidence.get(`${e}:${this.policies[e].min_head_seq}`);
            if (!(start?.candidates.size > 1)) reject("continuity", "MissingHead");
          }
        }
      }
      reject("continuity", "PredecessorMismatch");
    }
    const number = BigInt(previous?.publication_number ?? 0) + (refresh ? 0n : 1n);
    if (BigInt(head.publication_number) !== number) reject("continuity", "PublicationMismatch");
    if (!refresh) {
      if (commit) this.charge("target", commit);
      const { parents } = this.reader.target(head.target_cid, commit);
      const direct = previous ? parents.length === 1 && parents[0] === previous.target_cid : !parents.length;
      if (!direct) reject("continuity", "ParentMismatch");
    }
    this.path.push(head);
  }
}
