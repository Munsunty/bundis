import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R, type Reply } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { array, eq, keyword, number, replaceList, fail, replaceZ } from "./shared";
export function smove(c: C) {
  const s = c.storage,
    k = c.arg(0),
    dest = c.arg(1),
    m = c.arg(2),
    t = c.nowMs;
  if (!s.sIsMember(k, m, t)) return R.int(0);
  if (!eq(k, dest))
    s.withTransaction(() => {
      s.sAdd(dest, [m], t);
      s.sRem(k, [m], t);
    });
  return R.int(1);
}
export function smismember(c: C) {
  return R.array(c.args.slice(2).map((m) => R.int(+c.storage.sIsMember(c.arg(0), m, c.nowMs))));
}

type Pair = [Uint8Array, number];
export function order(a: Pair, b: Pair) {
  return a[1] - b[1] || Buffer.compare(a[0], b[0]);
}
export const scored = (pairs: Pair[], scores: boolean) =>
  R.array(pairs.map(([m, v]) => (scores ? R.array([R.bulk(m), R.double(v)]) : R.bulk(m))));

export function algebra(c: C) {
  const { storage: s, nowMs: t, cmd } = c;
  const z = cmd.startsWith("Z"),
    store = cmd.endsWith("STORE"),
    card = cmd.endsWith("CARD");
  const union = cmd.includes("UNION"),
    diff = cmd.includes("DIFF");
  let i = +store;
  const n = z || card ? number(c, i++, 1) : c.argc - i;
  if (i + n > c.argc) throw Errors.syntax();
  const keys = c.args.slice(i + 1, i + 1 + n);
  i += n;
  let limit = 0,
    withScores = false,
    aggregate = "SUM",
    weights: number[] = [];
  while (i < c.argc) {
    const opt = c.upper(i++);
    if (opt === "LIMIT" && card) limit = number(c, i++, 0);
    else if (opt === "WEIGHTS" && !diff && !card) weights = keys.map(() => c.float(i++));
    else if (opt === "AGGREGATE" && !diff && !card)
      aggregate = keyword(c, i++, "SUM", "MIN", "MAX", "COUNT");
    else if (opt === "WITHSCORES" && !store && !card) withScores = true;
    else throw Errors.syntax();
  }
  const results = new Map<string, Pair>();
  keys.forEach((k, index) => {
    const pairs: Pair[] =
      z && s.typeOf(k, t) === "zset"
        ? s.zRangeByRank(k, 0, -1, false, t)
        : s.sMembers(k, t).map((m) => [m, 1]);
    const seen = new Set<string>();
    for (const [m, score] of pairs) {
      const name = id(m);
      if (diff && index) {
        results.delete(name);
        continue;
      }
      const v = aggregate === "COUNT" ? 1 : score * (weights[index] ?? 1);
      const prev = results.get(name);
      seen.add(name);
      if (prev) {
        if (!z) continue;
        const sum =
          aggregate === "MIN"
            ? Math.min(prev[1], v)
            : aggregate === "MAX"
              ? Math.max(prev[1], v)
              : prev[1] + v;
        prev[1] = Number.isNaN(sum) ? 0 : sum;
      } else if (!index || union) results.set(name, [m, Number.isNaN(v) ? 0 : v]);
    }
    if (index && !union && !diff)
      for (const name of results.keys()) if (!seen.has(name)) results.delete(name);
  });
  if (card) return R.int(limit ? Math.min(limit, results.size) : results.size);
  const items = [...results.values()];
  if (z) return store ? replaceZ(c, c.arg(0), items) : scored(items.sort(order), withScores);
  const members = items.map((x) => x[0]);
  if (!store) return array(members);
  s.withTransaction(() => {
    s.del([c.arg(0)], t);
    if (members.length) s.sAdd(c.arg(0), members, t);
  });
  return R.int(members.length);
}

export function listEdit(c: C) {
  const { storage: s, nowMs: t, cmd } = c,
    k = c.arg(0);
  if (cmd === "LPUSHX" || cmd === "RPUSHX") {
    if (!s.exists(k, t)) return R.int(0);
    return R.int(cmd === "LPUSHX" ? s.lPush(k, c.args.slice(2), t) : s.rPush(k, c.args.slice(2), t));
  }
  const a = s.lRange(k, 0, -1, t);
  switch (cmd) {
    case "LSET": {
      const idx = number(c, 1);
      if (!a.length) fail("no such key");
      if (!a.at(idx)) fail("index out of range");
      a[idx < 0 ? a.length + idx : idx] = c.arg(2);
      replaceList(c, k, a, true);
      return R.ok();
    }
    case "LTRIM": {
      const items = s.lRange(k, number(c, 1), number(c, 2), t);
      if (a.length !== items.length) replaceList(c, k, items, true);
      return R.ok();
    }
    case "LINSERT": {
      const after = keyword(c, 1, "AFTER", "BEFORE") === "AFTER";
      if (!a.length) return R.int(0);
      const i = a.findIndex((x) => eq(x, c.arg(2)));
      if (i < 0) return R.int(-1);
      a.splice(i + Number(after), 0, c.arg(3));
      return replaceList(c, k, a, true);
    }
    case "LREM": {
      const count = number(c, 1);
      if (count < 0) a.reverse();
      let removed = 0;
      const kept = a.filter((v) => {
        if ((count === 0 || removed < Math.abs(count)) && eq(v, c.arg(2))) {
          removed++;
          return false;
        }
        return true;
      });
      if (removed) replaceList(c, k, count < 0 ? kept.reverse() : kept, true);
      return R.int(removed);
    }
    default: {
      let rank = 1,
        count: number | undefined,
        max = 0;
      for (let i = 2; i < c.argc; i += 2) {
        switch (keyword(c, i, "RANK", "COUNT", "MAXLEN")) {
          case "COUNT":
            count = number(c, i + 1, 0);
            break;
          case "MAXLEN":
            max = number(c, i + 1, 0);
            break;
          case "RANK":
            rank = number(c, i + 1);
            if (!rank) fail("RANK can't be zero");
            break;
        }
      }
      const out: Reply[] = [];
      let skip = Math.abs(rank) - 1;
      for (let i = 0; i < Math.min(max || a.length, a.length); i++) {
        const pos = rank < 0 ? a.length - 1 - i : i;
        if (!eq(a[pos]!, c.arg(1)) || skip-- > 0) continue;
        if (count === undefined) return R.int(pos);
        out.push(R.int(pos));
        if (out.length === count) break;
      }
      return count === undefined ? R.nullReply() : R.array(out);
    }
  }
}

function timeout(c: C, i: number) {
  const ms = c.float(i) * 1000;
  if (ms < 0 || ms > 2147483647) fail("timeout is negative or out of range");
  return ms;
}
export function move(c: C) {
  const { storage: s, cmd } = c,
    k = c.arg(0),
    dest = c.arg(1);
  const old = cmd.endsWith("RPOPLPUSH");
  const left = old ? false : keyword(c, 2, "LEFT", "RIGHT") === "LEFT";
  const pushLeft = old ? true : keyword(c, 3, "LEFT", "RIGHT") === "LEFT";
  const ms = cmd.startsWith("B") ? timeout(c, c.argc - 1) : undefined;
  return c.wait([k], ms, (t) => {
    const value = s.lIndex(k, left ? 0 : -1, t);
    if (value === null) return null;
    s.lLen(dest, t); // validate before removing from the source, including in the overlay
    return s.withTransaction(() => {
      const ttl = eq(k, dest) ? s.pttl(k, t) : -1;
      if (left) s.lPop(k, null, t);
      else s.rPop(k, null, t);
      if (pushLeft) s.lPush(dest, [value], t);
      else s.rPush(dest, [value], t);
      if (ttl >= 0) s.expireSet(dest, t + ttl, t);
      return R.bulk(value);
    });
  });
}

export function pop(c: C) {
  const { cmd, storage: s } = c,
    block = cmd.startsWith("B"),
    z = cmd.includes("Z"),
    multi = cmd.endsWith("MPOP");
  let keys: Uint8Array[],
    ms: number | undefined,
    count = 1,
    rev = false;
  if (block) ms = timeout(c, multi ? 0 : c.argc - 1);
  if (multi) {
    let i = +block;
    const n = number(c, i++, 1);
    if (i + n >= c.argc) throw Errors.syntax();
    keys = c.args.slice(i + 1, i + n + 1);
    i += n;
    rev = z ? keyword(c, i++, "MIN", "MAX") === "MAX" : keyword(c, i++, "LEFT", "RIGHT") === "RIGHT";
    if (i < c.argc) {
      keyword(c, i++, "COUNT");
      count = number(c, i++, 1);
    }
    if (i !== c.argc) throw Errors.syntax();
  } else {
    keys = block ? c.args.slice(1, -1) : [c.arg(0)];
    rev = z ? cmd.endsWith("MAX") : cmd === "BRPOP";
    if (!block && c.argc > 1) {
      if (c.argc !== 2) throw Errors.syntax();
      count = number(c, 1, 0);
    }
  }
  if (!count) return R.array([]);
  return c.wait(keys, ms, (t) => {
    for (const key of keys) {
      if (z) {
        const pairs = s.zRangeByRank(key, 0, count - 1, rev, t);
        if (!pairs.length) continue;
        s.zRem(
          key,
          pairs.map((p) => p[0]),
          t,
        );
        if (multi) return R.array([R.bulk(key), scored(pairs, true)]);
        if (!block && c.argc === 2) return scored(pairs, true);
        const [m, v] = pairs[0]!;
        const out = [R.bulk(m), R.double(v)];
        return R.array(block ? [R.bulk(key), ...out] : out);
      }
      const vals = (rev ? s.rPop(key, count, t) : s.lPop(key, count, t)) as Uint8Array[] | null;
      if (vals?.length) return R.array([R.bulk(key), multi ? array(vals) : R.bulk(vals[0]!)]);
    }
    return !block && !multi ? R.array([]) : null;
  });
}
