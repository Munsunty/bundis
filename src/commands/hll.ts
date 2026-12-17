import type { CommandContext as C } from "../engine/context";
import { RespError } from "../engine/errors";
import { R } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

// Redis-compatible 14-bit HyperLogLog with six-bit dense registers.
// Store a HYLL string, so COPY, expiry and other string operations work as usual.
const size = 1 << 14,
  length = 16 + (size * 6) / 8;
const mask = (1n << 64n) - 1n,
  mul = 0xc6a4a7935bd1e995n;
const mix = (v: bigint) => (v * mul) & mask;
function hash(a: Uint8Array) {
  let h = 0xadc83b19n ^ mix(BigInt(a.length));
  const view = new DataView(a.buffer, a.byteOffset, a.byteLength);
  let i = 0;
  for (; i + 8 <= a.length; i += 8) {
    const v = mix(view.getBigUint64(i, true));
    h = mix(h ^ mix(v ^ (v >> 47n)));
  }
  if (i < a.length) {
    for (let j = i; j < a.length; j++) h ^= BigInt(a[j]!) << BigInt(8 * (j - i));
    h = mix(h);
  }
  h = mix(h ^ (h >> 47n));
  return h ^ (h >> 47n);
}
function invalid(): never {
  throw new RespError("WRONGTYPE", "Key is not a valid HyperLogLog string value.");
}
function merge(out: Uint8Array, raw: Uint8Array | null) {
  if (!raw) return;
  if (raw.length < 16 || id(raw.subarray(0, 4)) !== "HYLL") invalid();
  if (raw[4] === 0 && raw.length === length) {
    for (let i = 0; i < size; i++) {
      const offset = 16 + Math.floor((i * 6) / 8),
        shift = (i * 6) % 8;
      const v = ((raw[offset]! | ((raw[offset + 1] ?? 0) << 8)) >> shift) & 63;
      if (v > 51) invalid();
      out[i] = Math.max(out[i]!, v);
    }
  } else if (raw[4] === 1) {
    let pos = 0;
    for (let i = 16; i < raw.length; i++) {
      const b = raw[i]!,
        v = b >= 128 ? 1 + ((b >> 2) & 31) : 0;
      if (b >= 64 && b < 128 && i + 1 >= raw.length) invalid();
      const n = b < 64 ? b + 1 : b < 128 ? 1 + (b - 64) * 256 + raw[++i]! : 1 + (b & 3);
      if (pos + n > size) invalid();
      for (let j = 0; j < n; j++, pos++) out[pos] = Math.max(v, out[pos]!);
    }
    if (pos !== size) invalid();
  } else invalid();
}
function dense(a: Uint8Array) {
  const out = Buffer.alloc(length);
  out.write("HYLL");
  out[15] = 128;
  for (let i = 0; i < size; i++) {
    const offset = 16 + Math.floor((i * 6) / 8),
      v = a[i]! << ((i * 6) % 8);
    out[offset] = out[offset]! | (v & 255);
    if (offset + 1 < length) out[offset + 1] = out[offset + 1]! | (v >> 8);
  }
  return out;
}
// Ertl's estimator corrects both empty and saturated registers.
function count(a: Uint8Array) {
  const hist = new Uint32Array(64);
  for (const v of a) hist[v] = hist[v]! + 1;
  if (hist[0] === size) return 0;
  let x = 1 - hist[51]! / size,
    tau = 1 - x;
  for (let f = 0.5; f > 1e-18; f /= 2) {
    x = Math.sqrt(x);
    tau -= (1 - x) ** 2 * f;
  }
  let sum = (size * tau) / 3;
  for (let i = 50; i > 0; i--) sum = (sum + hist[i]!) / 2;
  x = hist[0]! / size;
  let sigma = x;
  for (let f = 1; x > 0; f *= 2) {
    x *= x;
    sigma += f * x;
  }
  return Math.round((size * size) / (2 * Math.LN2 * (sum + size * sigma)));
}
export function hll(c: C) {
  const { storage: s, nowMs: t, cmd } = c;
  const registers = new Uint8Array(size),
    k = c.arg(0);
  if (cmd === "PFADD") {
    const raw = s.kvGet(k, t);
    merge(registers, raw);
    let changed = raw === null;
    for (const v of c.args.slice(2)) {
      const h = hash(v),
        idx = Number(h & 16383n);
      let bits = (h >> 14n) | (1n << 50n),
        rank = 1;
      while (!(bits & 1n)) {
        bits >>= 1n;
        rank++;
      }
      if (rank > registers[idx]!) {
        changed = true;
        registers[idx] = rank;
      }
    }
    if (changed) s.kvSet(k, dense(registers), t, { keepTtl: true });
    return R.int(+changed);
  }
  for (const key of c.args.slice(1)) merge(registers, s.kvGet(key, t));
  if (cmd === "PFCOUNT") return R.int(count(registers));
  s.kvSet(k, dense(registers), t, { keepTtl: true });
  return R.ok();
}
