import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R, type Reply } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { keyword, number, eq, expiry, fail } from "./shared";
import { matchPattern } from "../sidecar/pubsub";

export function getex(c: C) {
  const k = c.arg(0),
    s = c.storage,
    t = c.nowMs;
  let at: number | null | undefined;
  if (c.argc === 2 && c.upper(1) === "PERSIST") at = null;
  else if (c.argc === 3) at = expiry(c, 1);
  else if (c.argc !== 1) throw Errors.syntax();
  return s.withTransaction(() => {
    const value = s.kvGet(k, t);
    if (value !== null) {
      if (at === null) s.persist(k, t);
      else if (at !== undefined) s.expireSet(k, at, t);
    }
    return R.bulk(value);
  });
}
export function expiretime(c: C) {
  const ttl = c.storage.pttl(c.arg(0), c.nowMs);
  return R.int(ttl < 0 ? ttl : Math.round((ttl + c.nowMs) / (c.cmd === "EXPIRETIME" ? 1000 : 1)));
}
export function copy(c: C) {
  const k = c.arg(0),
    dest = c.arg(1),
    s = c.storage,
    t = c.nowMs;
  const clone = c.cmd === "COPY",
    nx = c.cmd === "RENAMENX";
  let replace = false,
    db = c.conn.db;
  for (let i = 2; i < c.argc; i++) {
    if (keyword(c, i, "REPLACE", "DB") === "REPLACE") replace = true;
    else {
      db = number(c, ++i, 0);
      if (db >= c.server.databases.length) fail("DB index is out of range");
    }
  }
  const dst = c.server.databases[db]!;
  if (clone && s === dst && eq(k, dest)) fail("source and destination objects are the same");
  const type = s.typeOf(k, t);
  if (!type) {
    if (clone) return R.int(0);
    fail("no such key");
  }
  if ((nx || (clone && !replace)) && dst.exists(dest, t)) return R.int(0);
  if (s === dst && eq(k, dest)) return R.ok();
  return s.withTransaction(() => {
    const ttl = s.pttl(k, t);
    dst.del([dest], t);
    switch (type) {
      case "string":
        dst.kvSet(dest, s.kvGet(k, t)!, t);
        break;
      case "stream":
        dst.kvSet(dest, s.streamGet(k, t)!, t, { stream: true });
        break;
      case "hash": {
        const fields = s.hGetAll(k, t);
        dst.hSet(dest, fields, t);
        for (const [field] of fields) {
          const at = s.fieldTime(k, field, t);
          if (at !== null) dst.setFieldTime(dest, field, at, t);
        }
        break;
      }
      case "list":
        dst.rPush(dest, s.lRange(k, 0, -1, t), t);
        break;
      case "set":
        dst.sAdd(dest, s.sMembers(k, t), t);
        break;
      case "zset":
        dst.zAdd(
          dest,
          s.zRangeByRank(k, 0, -1, false, t).map(([m, v]) => [v, m]),
          t,
        );
        break;
    }
    if (ttl >= 0) dst.expireSet(dest, t + ttl, t);
    if (!clone) s.del([k], t);
    return nx || clone ? R.int(1) : R.ok();
  });
}
export function keys(c: C) {
  const out: Reply[] = [];
  const pattern = c.cmd === "KEYS" ? id(c.arg(0)) : null;
  let last: Uint8Array | null = null,
    n = 0,
    chosen: Uint8Array | null = null;
  for (;;) {
    const batch = c.storage.keysAfter(last, 1024, c.nowMs);
    for (const k of batch) {
      if (pattern === null) {
        if (Math.random() * ++n < 1) chosen = k;
      } else if (matchPattern(pattern, id(k))) out.push(R.bulk(k));
    }
    if (batch.length < 1024) break;
    last = batch.at(-1)!;
  }
  return pattern === null ? R.bulk(chosen) : R.array(out);
}

// Cursor tokens refer to the last examined byte string, not an offset.
// Deleting keys from a previous page cannot shift the next one.
const cursors = new WeakMap<C["server"], Map<string, Uint8Array>>();
let sequence = 0;
export function scan(c: C) {
  const root = c.cmd === "SCAN",
    s = c.storage,
    t = c.nowMs;
  let i = root ? 0 : 1;
  const token = c.str(i++);
  if (!/^\d+$/.test(token)) fail("invalid cursor");
  let count = 10,
    pattern = "*",
    type = "",
    noval = false;
  while (i < c.argc) {
    const opt = c.upper(i++);
    if (opt === "COUNT") count = Math.min(number(c, i++, 1), 100000);
    else if (opt === "MATCH") pattern = id(c.arg(i++));
    else if (opt === "TYPE" && root) type = c.str(i++).toLowerCase();
    else if (opt === "NOVALUES" && c.cmd === "HSCAN") noval = true;
    else throw Errors.syntax();
  }
  let table = cursors.get(c.server);
  if (!table) cursors.set(c.server, (table = new Map()));
  const last = table.get(token) ?? null;
  let rows: [Uint8Array, Uint8Array?][];
  if (root) rows = s.keysAfter(last, count + 1, t).map((k) => [k]);
  else {
    const k = c.arg(0);
    if (c.cmd === "HSCAN") rows = s.hGetAll(k, t);
    else if (c.cmd === "SSCAN") rows = s.sMembers(k, t).map((m) => [m]);
    else rows = s.zRangeByRank(k, 0, -1, false, t).map(([m, v]) => [m, Buffer.from(String(v))]);
    rows.sort((a, b) => Buffer.compare(a[0], b[0]));
    if (last) rows = rows.filter(([m]) => Buffer.compare(m, last) > 0);
  }
  let next = "0";
  if (rows.length > count) {
    next = String(++sequence);
    table.set(next, rows[count - 1]![0]);
    if (table.size > 4096) table.delete(table.keys().next().value!);
  }
  const out: Reply[] = [];
  for (const [k, v] of rows.slice(0, count)) {
    if (!matchPattern(pattern, id(k)) || (type && s.typeOf(k, t) !== type)) continue;
    out.push(R.bulk(k));
    if (v && !noval) out.push(R.bulk(v));
  }
  return R.array([R.bulk(next), R.array(out)]);
}
