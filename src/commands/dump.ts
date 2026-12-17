import type { CommandContext as C } from "../engine/context";
import { R } from "../resp/types";

import { bytes } from "./shared";
import { readStream, type Stream } from "./stream";

// Uncompressed RDB objects can be restored regardless of the destination's
// listpack/intset thresholds. All variable-size payloads are length-prefixed.
const crcTable = Array.from({ length: 256 }, (_, i) => {
  let v = BigInt(i);
  for (let j = 0; j < 8; j++) v = (v >> 1n) ^ (v & 1n ? 0x95ac9329ac4bc9b5n : 0n);
  return v;
});
export function checksum(data: Uint8Array) {
  let n = 0n;
  for (const byte of data) n = crcTable[Number(n & 255n) ^ byte]! ^ (n >> 8n);
  return n;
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
    let size = 5 + s.length;
    const back = [size & 127];
    while (size >= 128) {
      size >>>= 7;
      back[0] = back[0]! | 128;
      back.unshift(size & 127);
    }
    parts.push(b, bytes(s), Uint8Array.from(back));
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
