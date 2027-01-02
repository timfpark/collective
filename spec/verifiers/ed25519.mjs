import { createHash } from "node:crypto";

// RFC 8032, public verification inputs only. BigInt is not constant time.
const P = (1n << 255n) - 19n;
const L = (1n << 252n) + 27742317777372353535851937790883648493n;
const D = mod(-121665n * pow(121666n, P - 2n));
const sqrtMinusOne = pow(2n, (P - 1n) / 4n);
const identity = { x: 0n, y: 1n, z: 1n, t: 0n };
const base = decodePoint(Buffer.from("58" + "66".repeat(31), "hex"));

function littleEndian(bytes) {
  let n = 0n;
  for (let i = bytes.length - 1; i >= 0; i--) n = (n << 8n) | BigInt(bytes[i]);
  return n;
}

function mod(n) {
  const r = n % P;
  return r < 0n ? r + P : r;
}

function pow(n, exponent) {
  let result = 1n;
  for (; exponent; exponent >>= 1n) {
    if (exponent & 1n) result = result * n % P;
    n = n * n % P;
  }
  return result;
}

// Complete Edwards addition in extended coordinates (X/Z, Y/Z, XY/Z = T).
function add(p, q) {
  const a = (p.y - p.x) * (q.y - q.x) % P;
  const b = (p.y + p.x) * (q.y + q.x) % P;
  const c = 2n * D * p.t * q.t % P;
  const d = 2n * p.z * q.z % P;
  const e = b - a, f = d - c, g = d + c, h = b + a;
  return { x: e * f % P, y: g * h % P, z: f * g % P, t: e * h % P };
}

function equal(p, q) {
  return (p.x * q.z - q.x * p.z) % P === 0n && (p.y * q.z - q.y * p.z) % P === 0n;
}

function multiply(n, point) {
  let result = identity;
  for (; n; n >>= 1n) {
    if (n & 1n) result = add(result, point);
    point = add(point, point);
  }
  return result;
}

function decodePoint(bytes) {
  if (bytes.length !== 32) return null;
  const encoded = littleEndian(bytes);
  const sign = encoded >> 255n;
  const y = encoded & ((1n << 255n) - 1n);
  if (y >= P) return null;

  const y2 = y * y % P;
  const x2 = mod((y2 - 1n) * pow(mod(D * y2 + 1n), P - 2n));
  let x = pow(x2, (P + 3n) / 8n);
  if (x * x % P !== x2) x = x * sqrtMinusOne % P;
  if (x * x % P !== x2 || (x === 0n && sign)) return null;
  if ((x & 1n) !== sign) x = P - x;
  const point = { x, y, z: 1n, t: x * y % P };
  return equal(multiply(8n, point), identity) ? null : point;
}

export function validPublicKey(key) {
  return decodePoint(key) !== null;
}

export function verifySignature(key, input, signature) {
  if (signature.length !== 64) return false;
  const r = signature.subarray(0, 32);
  const s = littleEndian(signature.subarray(32));
  const A = decodePoint(key);
  const R = decodePoint(r);
  if (!A || !R || s >= L) return false;
  const digest = createHash("sha512").update(r).update(key).update(input).digest();
  const k = littleEndian(digest) % L;
  return equal(multiply(s, base), add(R, multiply(k, A)));
}
