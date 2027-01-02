import { strict as assert } from "node:assert";
import { readFileSync, readdirSync } from "node:fs";
import { join } from "node:path";
import { test } from "node:test";
import suite from "../vectors/public-object-read-v1/manifest.json" with { type: "json" };
import objectTable from "../vectors/public-object-v1/bindings.json" with { type: "json" };
import historyTable from "../vectors/public-history-v1/bindings.json" with { type: "json" };
import { checkHex } from "./fixtures.mjs";
import { PublicReader, VerificationError, objectBounds } from "./public.mjs";

const reader = new PublicReader(objectTable, historyTable);
const requests = join(import.meta.dirname, "../vectors/public-object-read-v1");
const objects = join(import.meta.dirname, "../vectors/public-object-v1");
const get = "v1.object.get";

function decode(operation, request) {
  function reject(code) {
    throw new VerificationError(0, code, {}, "Request");
  }
  if (operation !== get) reject("Rejected");
  if (request.length > 259) reject("TooLarge");
  const version = request[0];
  if (!version || version === 0xff) reject("MalformedEncoding");
  if (version >= 0x80) reject("DraftNotAllowed");
  if (version !== 1) reject("UnsupportedVersion");
  return reader.standalone("cid", request.subarray(1));
}

function responseError({ step, code }, raw) {
  if (code === "RawObjectTooLarge") return "MalformedResponse";
  if (code === "CidMismatch") return "IntegrityMismatch";
  assert.equal(step, 2);
  if (code === "DraftNotAllowed" && raw[0] >= 0x80) return "UnknownEnvelopeVersion";
  return code === "UnknownEnvelopeVersion" ? code : "InvalidEnvelope";
}

assert.equal(suite.format, "public-object-read-v1");
assert.equal(suite.operation, get);
assert.equal(suite.wire_version, "01");
assert.deepEqual(suite.bounds, {
  min_request_bytes: 5, max_request_bytes: 259,
  max_response_bytes: objectBounds.max_raw_bytes, max_links: objectBounds.max_links,
});

for (const group of ["valid", "boundary", "malformed"]) {
  const files = readdirSync(join(requests, group)).map(name => `${group}/${name}`);
  assert(files.length > 0);
  assert.deepEqual(files.sort(), suite[group].map(row => row.file).sort());
  for (const row of suite[group]) {
    test(`${suite.format}/${row.file}`, () => {
      const frame = readFileSync(join(requests, row.file));
      if (group === "malformed") {
        checkHex(frame, row.raw_hex, "request");
        assert.throws(() => decode(suite.operation, frame), error =>
          error instanceof VerificationError && error.problem.code === row.expected_error);
        return;
      }
      const cid = decode(suite.operation, frame);
      assert.equal(cid, row.cid);
      checkHex(frame, "01" + row.cid, "request");
      if (!cid.startsWith(reader.ids.CID + reader.ids.SHA256)) {
        assert.equal(row.expected_error, "NotFound");
        assert.equal(row.response, undefined);
        return;
      }
      const raw = readFileSync(join(objects, row.response));
      const verified = reader.verify(cid, raw);
      assert.equal(verified.raw, raw);
      assert.equal(row.expected_error, undefined);
    });
  }
}

assert(suite.invalid_responses.length > 0);
for (const row of suite.invalid_responses) {
  test(`${suite.format}/reply/${row.response}`, () => {
    const cid = decode(suite.operation, Buffer.from("01" + row.cid, "hex"));
    const raw = readFileSync(join(objects, row.response));
    assert.throws(() => reader.verify(cid, raw), error => {
      if (!(error instanceof VerificationError)) throw error;
      assert.equal(responseError(error.problem, raw), row.expected_error);
      assert.equal(error.problem.fault, row.fault);
      return true;
    });
  });
}

test("only the selected operation and peer wire version can frame a public CID", () => {
  const frame = readFileSync(join(requests, "valid/leaf.bin"));
  assert.throws(() => decode("v1.object.has", frame), VerificationError);
  for (let version = 0; version <= 255; version++) {
    if (version === 1) continue;
    frame[0] = version;
    assert.throws(() => decode(get, frame), VerificationError);
  }
});
