import type { CommandContext as C } from "../engine/context";
import { Errors, RespError } from "../engine/errors";
import { R } from "../resp/types";

import { bytes, deadline, fail } from "./shared";
import { readStream, type Stream } from "./stream";

// Uncompressed RDB objects can be restored regardless of the destination's
// listpack/intset thresholds. All variable-size payloads are length-prefixed.
// CRC-64/Jones as two 32-bit halves: the server is single-threaded, and BigInt
// arithmetic per byte costs about 35 ms per MiB of payload.
const crcHi = new Uint32Array(256),
  crcLo = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let v = BigInt(i);
  for (let j = 0; j < 8; j++) v = (v >> 1n) ^ (v & 1n ? 0x95ac9329ac4bc9b5n : 0n);
  crcHi[i] = Number(v >> 32n);
  crcLo[i] = Number(v & 0xffffffffn);
}
export function checksum(data: Uint8Array) {
  let hi = 0,
    lo = 0;
  for (let k = 0; k < data.length; k++) {
    const i = (lo ^ data[k]!) & 255;
    lo = ((lo >>> 8) | (hi << 24)) ^ crcLo[i]!;
    hi = (hi >>> 8) ^ crcHi[i]!;
  }
  return (BigInt(hi >>> 0) << 32n) | BigInt(lo >>> 0);
}
export class Rdb {
  chunks: Uint8Array[] = [];
  byte(n: number) {
    this.chunks.push(Uint8Array.of(n));
  }
  len(n: bigint | number) {
    const v = BigInt(n);
    if (v < 64n) this.byte(Number(v));
    else if (v < 16384n) {
      this.byte(64 + Number(v >> 8n));
      this.byte(Number(v & 255n));
    } else if (v <= 4294967295n) {
      const b = Buffer.alloc(5);
      b[0] = 128;
      b.writeUInt32BE(Number(v), 1);
      this.chunks.push(b);
    } else {
      const b = Buffer.alloc(9);
      b[0] = 129;
      b.writeBigUInt64BE(v, 1);
      this.chunks.push(b);
    }
  }
  str(data: Uint8Array) {
    this.len(data.length);
    this.chunks.push(data);
  }
  time(ms: number) {
    const b = Buffer.alloc(8);
    b.writeBigInt64LE(BigInt(ms));
    this.chunks.push(b);
  }
  finish(version = 11) {
    this.byte(version);
    this.byte(0);
    const data = Buffer.concat(this.chunks),
      tail = Buffer.alloc(8);
    tail.writeBigUInt64LE(checksum(data));
    return Buffer.concat([data, tail]);
  }
}

// Bytes of the length that trails a listpack element. Redis counts 7-bit
// groups with these exact bounds, so 16383 already takes three bytes.
const backlen = (n: number) => (n <= 127 ? 1 : n < 16383 ? 2 : n < 2097151 ? 3 : n < 268435455 ? 4 : 5);

// One stream entry per listpack. Each is its own master entry with zero ID deltas.
function pack(fields: string[]) {
  const parts: Uint8Array[] = [];
  const integer = (n: number) => {
    if (n < 128) parts.push(Uint8Array.of(n, 1));
    else {
      const b = Buffer.alloc(6);
      b[0] = 243;
      b.writeInt32LE(n, 1);
      b[5] = 5;
      parts.push(b);
    }
  };
  const value = (s: string) => {
    const b = Buffer.alloc(5);
    b[0] = 240;
    b.writeUInt32LE(s.length, 1);
    // Most significant group first; every byte but the first has the high bit.
    const back = new Uint8Array(backlen(5 + s.length));
    for (let j = back.length - 1, v = 5 + s.length; j >= 0; j--, v = Math.floor(v / 128))
      back[j] = (v & 127) | (j ? 128 : 0);
    parts.push(b, bytes(s), back);
  };
  const n = fields.length / 2;
  integer(1);
  integer(0);
  integer(n);
  for (let i = 0; i < fields.length; i += 2) value(fields[i]!);
  integer(0);
  integer(2);
  integer(0);
  integer(0);
  for (let i = 1; i < fields.length; i += 2) value(fields[i]!);
  integer(n + 3);
  const out = Buffer.concat([Buffer.alloc(6), ...parts, Uint8Array.of(255)]);
  out.writeUInt32LE(out.length);
  out.writeUInt16LE(Math.min(65535, 8 + fields.length), 4);
  return out;
}
function stream(w: Rdb, x: Stream) {
  const ids = (s: string) => s.split("-").map(BigInt);
  const key = (s: string) => {
    const b = Buffer.alloc(16);
    ids(s).forEach((v, i) => b.writeBigUInt64BE(v, i * 8));
    return b;
  };
  const pair = (s: string) => ids(s).forEach((v) => w.len(v));
  w.byte(21);
  w.len(x.entries.length);
  for (const [k, fields] of x.entries) {
    w.str(key(k));
    w.str(pack(fields));
  }
  w.len(x.entries.length);
  pair(x.last);
  pair(x.entries[0]?.[0] ?? "0-0");
  pair(x.deleted);
  w.len(x.added);
  w.len(x.groups.length);
  for (const g of x.groups) {
    w.str(bytes(g.name));
    pair(g.last);
    w.len(BigInt.asUintN(64, BigInt(g.read ?? -1)));
    w.len(g.pending.length);
    for (const p of g.pending) {
      w.chunks.push(key(p.key));
      w.time(p.time);
      w.len(p.count);
    }
    w.len(g.consumers.length);
    for (const u of g.consumers) {
      w.str(bytes(u.name));
      w.time(u.seen);
      w.time(u.active ?? -1);
      const pending = g.pending.filter((p) => p.owner === u.name);
      w.len(pending.length);
      for (const p of pending) w.chunks.push(key(p.key));
    }
  }
}
export function dump(c: C) {
  const { storage: s, nowMs: t } = c,
    k = c.arg(0),
    w = new Rdb();
  const type = s.typeOf(k, t);
  let version = 11;
  switch (type) {
    case null:
      return R.nullReply();
    case "string":
      w.byte(0);
      w.str(s.kvGet(k, t)!);
      break;
    case "list":
    case "set": {
      const list = type === "list",
        a = list ? s.lRange(k, 0, -1, t) : s.sMembers(k, t);
      w.byte(list ? 1 : 2);
      w.len(a.length);
      for (const x of a) w.str(x);
      break;
    }
    case "hash": {
      const rows = s.hGetAll(k, t),
        times = rows.map(([f]) => s.fieldTime(k, f, t));
      const min = times.reduce<number>((v, a) => Math.min(v, a ?? Infinity), Infinity);
      const ttl = min !== Infinity;
      w.byte(ttl ? 24 : 4);
      if (ttl) {
        version = 12;
        w.time(min);
      }
      w.len(rows.length);
      rows.forEach(([f, v], i) => {
        if (ttl) w.len(times[i] == null ? 0 : times[i]! - min + 1);
        w.str(f);
        w.str(v);
      });
      break;
    }
    case "zset": {
      const rows = s.zRangeByRank(k, 0, -1, true, t);
      w.byte(5);
      w.len(rows.length);
      for (const [m, v] of rows) {
        w.str(m);
        const b = Buffer.alloc(8);
        b.writeDoubleLE(v);
        w.chunks.push(b);
      }
      break;
    }
    case "stream":
      stream(w, readStream(c, k)!);
      break;
  }
  return R.bulk(w.finish(version));
}

// ── RESTORE ─────────────────────────────────────────────────────────────────
// Reads back exactly what DUMP above writes. Redis's compact encodings
// (listpack, intset, quicklist, LZF and integer strings) are refused as bad
// data instead of being guessed at.

const VERSION = 12;
const badData = () => new RespError("ERR", "Bad data format");

class Reader {
  #at = 0;
  constructor(private readonly data: Buffer) {}
  get left() {
    return this.data.length - this.#at;
  }
  take(n: number): Buffer {
    if (!(n >= 0 && n <= this.left)) throw badData();
    return this.data.subarray(this.#at, (this.#at += n));
  }
  byte() {
    return this.take(1)[0]!;
  }
  /** A length or other unsigned integer, as {@link Rdb.len} writes it. */
  big(): bigint {
    const b = this.byte();
    if (b < 64) return BigInt(b);
    if (b < 128) return BigInt(((b & 63) << 8) | this.byte());
    if (b === 128) return BigInt(this.take(4).readUInt32BE());
    if (b === 129) return this.take(8).readBigUInt64BE();
    throw badData();
  }
  /** A count of elements that each take at least `size` bytes of what is left. */
  count(size: number): number {
    const n = this.big();
    if (n * BigInt(size) > BigInt(this.left)) throw badData();
    return Number(n);
  }
  /** A plain number that is not a count of what follows. */
  num(): number {
    const n = this.big();
    if (n > BigInt(Number.MAX_SAFE_INTEGER)) throw badData();
    return Number(n);
  }
  /** An owned copy: a restored value must not pin the whole payload. */
  str(): Uint8Array {
    return new Uint8Array(this.take(this.count(1)));
  }
  text() {
    return this.take(this.count(1)).toString("latin1");
  }
  time(): number {
    const ms = Number(this.take(8).readBigInt64LE());
    if (!Number.isSafeInteger(ms)) throw badData();
    return ms;
  }
  /** A stream ID as two lengths. */
  pair() {
    return this.big() + "-" + this.big();
  }
  /** A stream ID as 16 big-endian bytes (the form that sorts in a radix tree). */
  id(): [bigint, bigint] {
    const b = this.take(16);
    return [b.readBigUInt64BE(0), b.readBigUInt64BE(8)];
  }
}

/** Elements of a listpack: integers as bigint, everything else as latin1 text. */
function unpack(lp: Buffer): (bigint | string)[] {
  const end = lp.length - 1;
  if (lp.length < 7 || lp.readUInt32LE(0) !== lp.length || lp[end] !== 255) throw badData();
  const out: (bigint | string)[] = [];
  let i = 6;
  while (i < end) {
    const b = lp[i]!;
    // Size of the encoding byte(s) plus, for integers, the value itself.
    const head = b < 192 ? 1 : b < 240 ? 2 : b === 240 ? 5 : b === 241 ? 3 : b === 242 ? 4 : b === 243 ? 5 : 9;
    if (b > 244 || i + head > end) throw badData();
    let size = head;
    if (b < 128) out.push(BigInt(b));
    else if (b < 192 || (b >= 224 && b <= 240)) {
      size += b < 192 ? b & 63 : b < 240 ? ((b & 15) << 8) | lp[i + 1]! : lp.readUInt32LE(i + 1);
      if (i + size > end) throw badData();
      out.push(lp.toString("latin1", i + head, i + size));
    } else if (b < 224) {
      const v = ((b & 31) << 8) | lp[i + 1]!;
      out.push(BigInt(v < 4096 ? v : v - 8192));
    } else if (b === 244) out.push(lp.readBigInt64LE(i + 1));
    else out.push(BigInt(lp.readIntLE(i + 1, head - 1)));
    // Each element ends with its own length, for walking backwards.
    i += size + backlen(size);
  }
  if (i !== end) throw badData();
  return out;
}

const U64 = 18446744073709551615n;
function loadStream(r: Reader): Stream {
  const entries: Stream["entries"] = [];
  let top: [bigint, bigint] = [0n, 0n];
  for (let nodes = r.count(18); nodes > 0; nodes--) {
    if (r.big() !== 16n) throw badData();
    const [ms, seq] = r.id();
    const items = unpack(r.take(r.count(1)));
    let at = 0;
    const next = () => {
      if (at >= items.length) throw badData();
      return items[at++]!;
    };
    const int = () => {
      const v = next();
      if (typeof v === "string" && !/^-?\d{1,19}$/.test(v)) throw badData();
      return BigInt(v);
    };
    const text = () => String(next());
    const size = () => {
      const n = int();
      if (n < 0n || n > BigInt(items.length)) throw badData();
      return Number(n);
    };
    // Master entry: live count, deleted count, then the field names that
    // entries flagged SAMEFIELDS (2) share. DELETED (1) entries are skipped.
    const live = size(),
      dead = size();
    const shared = Array.from({ length: size() }, text);
    if (int() !== 0n) throw badData();
    for (let n = live + dead; n > 0; n--) {
      const flags = int();
      const id: [bigint, bigint] = [ms + int(), seq + int()];
      const fields: string[] = [];
      if (flags & 2n) for (const name of shared) fields.push(name, text());
      else for (let pairs = size(); pairs > 0; pairs--) fields.push(text(), text());
      int(); // element count of this entry
      if (flags & 1n) continue;
      // IDs fit 64 bits and only grow; 0-0 is never an entry.
      if (id[1] < 0n || id[0] > U64 || id[1] > U64 || id[0] < top[0] || (id[0] === top[0] && id[1] <= top[1]))
        throw badData();
      top = id;
      entries.push([id.join("-"), fields]);
    }
    if (at !== items.length) throw badData();
  }
  if (r.big() !== BigInt(entries.length)) throw badData();
  const x: Stream = { last: r.pair(), deleted: "0-0", added: 0, entries, groups: [] };
  const [lastMs, lastSeq] = x.last.split("-").map(BigInt) as [bigint, bigint];
  if (lastMs < top[0] || (lastMs === top[0] && lastSeq < top[1])) throw badData();
  r.pair(); // first entry ID: implied by the entries
  x.deleted = r.pair();
  const added = r.big();
  if (added > BigInt(Number.MAX_SAFE_INTEGER)) throw badData();
  x.added = Number(added);
  for (let groups = r.count(5); groups > 0; groups--) {
    const name = r.text(),
      last = r.pair(),
      read = r.big();
    const pending: Stream["groups"][number]["pending"] = [];
    const unowned = new Map<string, (typeof pending)[number]>();
    for (let n = r.count(25); n > 0; n--) {
      const key = r.id().join("-"),
        time = r.time(),
        count = r.num();
      if (unowned.has(key)) throw badData();
      const delivery = { key, owner: "", time, count };
      pending.push(delivery);
      unowned.set(key, delivery);
    }
    const consumers: Stream["groups"][number]["consumers"] = [];
    for (let n = r.count(18); n > 0; n--) {
      const user = r.text(),
        seen = r.time(),
        active = r.time();
      consumers.push({ name: user, seen, active: active < 0 ? null : active });
      for (let owned = r.count(16); owned > 0; owned--) {
        const key = r.id().join("-"),
          delivery = unowned.get(key);
        if (!delivery) throw badData();
        delivery.owner = user;
        unowned.delete(key);
      }
    }
    if (unowned.size) throw badData();
    // An unknown read counter is stored as the all-ones value.
    if (read !== U64 && read > BigInt(Number.MAX_SAFE_INTEGER)) throw badData();
    x.groups.push({ name, last, read: read === U64 ? null : Number(read), pending, consumers });
  }
  return x;
}

/** RESTORE key ttl serialized-value [REPLACE] [ABSTTL] [IDLETIME seconds] [FREQ frequency] */
export function restore(c: C) {
  const { storage: s, nowMs: t } = c,
    k = c.arg(0);
  let replace = false,
    absolute = false,
    hint = "";
  for (let i = 3; i < c.argc; i++) {
    const opt = c.upper(i);
    if (opt === "REPLACE") replace = true;
    else if (opt === "ABSTTL") absolute = true;
    else if ((opt === "IDLETIME" || opt === "FREQ") && i + 1 < c.argc && (!hint || hint === opt)) {
      // Eviction hints are checked like Redis and then dropped: nothing here evicts by them.
      const v = c.int(++i);
      if (opt === "IDLETIME" && v < 0n) fail("Invalid IDLETIME value, must be >= 0");
      if (opt === "FREQ" && (v < 0n || v > 255n)) fail("Invalid FREQ value, must be >= 0 and <= 255");
      hint = opt;
    } else throw Errors.syntax();
  }
  if (!replace && s.exists(k, t)) throw new RespError("BUSYKEY", "Target key name already exists.");
  const ttl = c.int(1);
  if (ttl < 0n) fail("Invalid TTL value, must be >= 0");
  const at = ttl === 0n ? null : Number(ttl) + (absolute ? 0 : t);
  if (at !== null && !Number.isSafeInteger(at)) throw Errors.invalidExpire("restore");

  // <object> <2-byte version> <8-byte CRC-64 of everything in front of it>
  const raw = c.arg(2),
    payload = Buffer.from(raw.buffer, raw.byteOffset, raw.byteLength),
    body = payload.length - 10;
  if (
    body < 1 ||
    payload.readUInt16LE(body) > VERSION ||
    payload.readBigUInt64LE(body + 2) !== checksum(payload.subarray(0, body + 2))
  )
    fail("DUMP payload version or checksum are wrong");

  const r = new Reader(payload.subarray(1, body));
  const strings = (size: number) => Array.from({ length: r.count(size) }, () => r.str());
  let create: (() => void) | null;
  switch (payload[0]) {
    case 0: {
      const value = r.str();
      create = () => s.kvSet(k, value, t);
      break;
    }
    case 1:
    case 2: {
      const items = strings(1),
        list = payload[0] === 1;
      create = items.length ? () => (list ? s.rPush(k, items, t) : s.sAdd(k, items, t)) : null;
      break;
    }
    case 4:
    case 24: {
      const timed = payload[0] === 24,
        min = timed ? r.time() : 0;
      const rows: [Uint8Array, Uint8Array, number | null][] = [];
      for (let n = r.count(timed ? 3 : 2); n > 0; n--) {
        const offset = timed ? r.num() : 0;
        if (!Number.isSafeInteger(min + offset)) throw badData();
        rows.push([r.str(), r.str(), offset ? min + offset - 1 : null]);
      }
      // A field whose deadline has passed is already gone.
      const live = rows.filter((row) => row[2] === null || row[2] > t);
      create = rows.length
        ? () => {
            if (!live.length) return;
            s.hSet(
              k,
              live.map(([field, value]) => [field, value] as const),
              t,
            );
            for (const [field, , when] of live) if (when !== null) deadline(c, k, field, when);
          }
        : null;
      break;
    }
    case 5: {
      const rows: [number, Uint8Array][] = [];
      for (let n = r.count(9); n > 0; n--) {
        const member = r.str(),
          score = r.take(8).readDoubleLE();
        if (Number.isNaN(score)) throw badData();
        rows.push([score, member]);
      }
      create = rows.length ? () => s.zAdd(k, rows, t) : null;
      break;
    }
    case 21: {
      const x = loadStream(r);
      create = () => s.kvSet(k, Buffer.from(JSON.stringify(x)), t, { stream: true });
      break;
    }
    default:
      throw badData();
  }
  // An empty collection is not a key, and nothing may follow the object.
  if (!create || r.left) throw badData();
  const put = create;
  return s.withTransaction(() => {
    if (replace) s.del([k], t);
    // An expiry that has already passed leaves no key behind.
    if (at === null || at > t) {
      put();
      if (at !== null) s.expireSet(k, at, t);
    }
    return R.ok();
  });
}
