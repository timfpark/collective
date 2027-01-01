// Independent DPC-6a fixture: one linkless draft data leaf, not a general decoder.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { brotliCompressSync, brotliDecompressSync, constants } from "node:zlib";

function cid(raw) {
  return Buffer.concat([Buffer.from([0x81, 0x81, 32]), createHash("sha256").update(raw).digest()]);
}

const entity = Buffer.concat([
  Buffer.from("e37cce6b9a644e45b790f50720473168", "hex"),
  Buffer.from("\x04data\x01\x80\x40", "latin1"),
  Buffer.alloc(8192, 42),
]);
const prefix = Buffer.from([0x81, 0, 0x81, 0x82, 0xd3, 0, 0, 0, 0, 0]);
prefix.writeUInt32LE(entity.length, 6);
const input = readFileSync(0);
const raw = input.subarray(35);
assert.ok(raw.length <= 1_048_607);
assert.deepEqual(input.subarray(0, 35), cid(raw));
assert.deepEqual(raw.subarray(0, prefix.length), prefix);
const frame = raw.subarray(prefix.length);
assert.equal(frame[0] & 15, 7);
const { buffer, engine } = brotliDecompressSync(frame, { info: true, maxOutputLength: entity.length });
assert.equal(engine.bytesWritten, frame.length);
assert.ok(buffer.equals(entity));

const reply = Buffer.concat([prefix, brotliCompressSync(entity, {
  params: {
    [constants.BROTLI_PARAM_QUALITY]: 4,
    [constants.BROTLI_PARAM_LGWIN]: 20,
  },
})]);
process.stdout.write(Buffer.concat([cid(reply), reply]));
