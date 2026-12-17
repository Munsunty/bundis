import type { CommandContext as C } from "../engine/context";
import { Errors, RespError } from "../engine/errors";
import { R, type Reply } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { bytes, number, keyword, fail } from "./shared";

// The state is one typed blob, committed together with the PEL and delivery
// cursors. Binary field names/values use reversible latin1, IDs stay decimal.
type Entry = [string, string[]];
type Delivery = { key: string; owner: string; time: number; count: number };
type Consumer = { name: string; seen: number; active: number | null };
type Group = {
  name: string;
  last: string;
  read: number | null;
  pending: Delivery[];
  consumers: Consumer[];
};
export type Stream = { last: string; deleted: string; added: number; entries: Entry[]; groups: Group[] };
const empty = (): Stream => ({ last: "0-0", deleted: "0-0", added: 0, entries: [], groups: [] });
export function readStream(c: C, key: Uint8Array, t = c.nowMs): Stream | null {
  const data = c.storage.streamGet(key, t);
  return data ? JSON.parse(Buffer.from(data).toString()) : null;
}
function save(c: C, k: Uint8Array, x: Stream, t = c.nowMs) {
  c.storage.kvSet(k, Buffer.from(JSON.stringify(x)), t, { keepTtl: true, stream: true });
}
const max = 18446744073709551615n;
function parse(s: string, upper = false) {
  if (!/^\d{1,20}(-\d{1,20})?$/.test(s)) fail("Invalid stream ID specified as stream command argument");
  const [a, b] = s.split("-");
  const ms = BigInt(a!),
    seq = b === undefined ? (upper ? max : 0n) : BigInt(b);
  if (ms > max || seq > max) fail("Invalid stream ID specified as stream command argument");
  return ms + "-" + seq;
}
function cmp(a: string, b: string) {
  const [ms, seq] = a.split("-").map(BigInt),
    [m, n] = b.split("-").map(BigInt);
  return Number(ms! - m! || seq! - n!);
}
function bound(text: string, lower: boolean) {
  if (text === "-") return () => lower;
  if (text === "+") return () => !lower;
  const excl = text.startsWith("("),
    v = parse(excl ? text.slice(1) : text, !lower);
  return (k: string) => {
    const d = cmp(k, v);
    return d === 0 ? !excl : lower ? d > 0 : d < 0;
  };
}
function nextId(x: Stream, text: string, t: number) {
  if (text === "*" || text.endsWith("-*")) {
    const [a, b] = x.last.split("-").map(BigInt);
    const ms =
      text === "*" ? (BigInt(t) > a! ? BigInt(t) : a!) : BigInt(parse(text.slice(0, -2)).split("-")[0]!);
    if (ms === a && b === max && text === "*" && ms < max) return ms + 1n + "-0";
    text = ms + "-" + (ms === a ? b! + 1n : 0n);
  }
  const next = parse(text);
  if (next === "0-0") fail("The ID specified in XADD must be greater than 0-0");
  if (cmp(next, x.last) <= 0)
    fail("The ID specified in XADD is equal or smaller than the target stream top item");
  return next;
}
const bulk = (s: string) => R.bulk(bytes(s));
const item = ([k, fields]: Entry) => R.array([R.bulk(k), R.array(fields.map(bulk))]);
const map = (data: Record<string, Reply>) => R.map(Object.entries(data).map(([k, v]) => [R.bulk(k), v]));
const noGroup = (): never => {
  throw new RespError("NOGROUP", "No such key or consumer group");
};
const group = (x: Stream, name: string) => x.groups.find((g) => g.name === name) ?? noGroup();
function consumer(g: Group, name: string, now: number) {
  let user = g.consumers.find((u) => u.name === name);
  if (!user) {
    user = { name, seen: now, active: null };
    g.consumers.push(user);
  }
  user.seen = now;
  return user;
}
function trim(c: C, x: Stream, i: number) {
  const mode = keyword(c, i++, "MAXLEN", "MINID");
  const approx = c.upper(i) === "~";
  if (approx || c.upper(i) === "=") i++;
  const threshold = mode === "MAXLEN" ? number(c, i++, 0) : parse(c.str(i++));
  let count =
    typeof threshold === "number"
      ? Math.max(0, x.entries.length - threshold)
      : x.entries.filter(([k]) => cmp(k, threshold) < 0).length;
  if (i < c.argc && c.upper(i) === "LIMIT") {
    if (!approx) throw Errors.syntax();
    const limit = number(c, ++i, 0);
    i++;
    if (limit) count = Math.min(count, limit);
  }
  return { i, count };
}
export function stream(c: C) {
  const cmd = c.cmd,
    k = c.arg(0),
    x = readStream(c, k) ?? empty();
  if (cmd === "XLEN") return R.int(x.entries.length);
  if (cmd === "XRANGE" || cmd === "XREVRANGE") {
    const rev = cmd === "XREVRANGE";
    const lo = bound(c.str(rev ? 2 : 1), true),
      hi = bound(c.str(rev ? 1 : 2), false);
    let count = x.entries.length;
    if (c.argc !== 3) {
      if (c.argc !== 5) throw Errors.syntax();
      keyword(c, 3, "COUNT");
      count = Math.max(0, number(c, 4));
    }
    if (rev) x.entries.reverse();
    return R.array(
      x.entries
        .filter(([k]) => lo(k) && hi(k))
        .slice(0, count)
        .map(item),
    );
  }
  if (cmd === "XADD") {
    let i = 1,
      skip = false,
      trimAt = -1;
    while (i < c.argc) {
      const o = c.upper(i);
      if (o === "NOMKSTREAM") {
        skip = true;
        i++;
      } else if ((o === "MAXLEN" || o === "MINID") && trimAt < 0) {
        trimAt = i;
        i = trim(c, x, i).i;
      } else break;
    }
    if ((c.argc - i) % 2 !== 1 || i + 2 >= c.argc) throw Errors.wrongArgs(cmd);
    if (skip && !c.storage.exists(k, c.nowMs)) return R.nullReply();
    x.last = nextId(x, c.str(i), c.nowMs);
    x.entries.push([x.last, c.args.slice(i + 2).map(id)]);
    x.added++;
    if (trimAt >= 0) x.entries.splice(0, trim(c, x, trimAt).count);
    save(c, k, x);
    return R.bulk(x.last);
  }
  if (cmd === "XSETID") {
    const top = parse(c.str(1));
    if (!c.storage.exists(k, c.nowMs)) fail("no such key");
    if (cmp(top, x.entries.at(-1)?.[0] ?? "0-0") < 0)
      fail("The ID specified in XSETID is smaller than the target stream top item");
    x.last = top;
    for (let i = 2; i < c.argc; i += 2) {
      if (keyword(c, i, "ENTRIESADDED", "MAXDELETEDID") === "ENTRIESADDED")
        x.added = number(c, i + 1, x.entries.length);
      else x.deleted = parse(c.str(i + 1));
    }
    if (cmp(x.deleted, top) > 0)
      fail("The ID specified in XSETID is smaller than the provided max deleted entry ID");
    save(c, k, x);
    return R.ok();
  }
  const size = x.entries.length;
  if (cmd === "XTRIM") {
    const res = trim(c, x, 1);
    if (res.i !== c.argc) throw Errors.syntax();
    x.entries.splice(0, res.count);
  } else {
    const ids = new Set(c.args.slice(2).map((a) => parse(id(a))));
    x.entries = x.entries.filter(([key]) => {
      if (!ids.has(key)) return true;
      if (cmp(key, x.deleted) > 0) x.deleted = key;
      return false;
    });
  }
  if (size !== x.entries.length) save(c, k, x);
  return R.int(size - x.entries.length);
}

export function xgroup(c: C) {
  const op = keyword(c, 0, "CREATE", "DESTROY", "SETID", "CREATECONSUMER", "DELCONSUMER"),
    k = c.arg(1),
    name = id(c.arg(2)),
    data = readStream(c, k),
    x = data ?? empty();
  const g = x.groups.find((g) => g.name === name);
  let res: Reply = R.ok();
  if (op === "CREATE" || op === "SETID") {
    let mk = false,
      read: number | null = null;
    for (let i = 4; i < c.argc; i++) {
      if (c.upper(i) === "MKSTREAM" && op === "CREATE") mk = true;
      else if (c.upper(i) === "ENTRIESREAD") read = number(c, ++i, -1);
      else throw Errors.syntax();
    }
    if (!data && !mk) fail("The XGROUP subcommand requires the key to exist");
    const last = c.str(3) === "$" ? x.last : parse(c.str(3));
    if (read === null) {
      if (last === x.last) read = x.added;
      else if (last === "0-0" && x.added === x.entries.length) read = 0;
    }
    if (op === "CREATE") {
      if (g) throw new RespError("BUSYGROUP", "Consumer Group name already exists");
      x.groups.push({ name, last, read, consumers: [], pending: [] });
    } else {
      const a = g ?? noGroup();
      a.last = last;
      a.read = read;
    }
  } else if (op === "DESTROY") {
    c.requireExactArgc(3);
    if (!g) return R.int(0);
    x.groups = x.groups.filter((v) => v !== g);
    res = R.int(1);
  } else {
    c.requireExactArgc(4);
    const a = g ?? noGroup(),
      owner = id(c.arg(3));
    if (op === "CREATECONSUMER") {
      if (a.consumers.some((v) => v.name === owner)) return R.int(0);
      consumer(a, owner, c.nowMs);
      res = R.int(1);
    } else {
      const n = a.pending.length;
      a.pending = a.pending.filter((p) => p.owner !== owner);
      a.consumers = a.consumers.filter((u) => u.name !== owner);
      res = R.int(n - a.pending.length);
    }
  }
  save(c, k, x);
  return res;
}

export function xread(c: C) {
  const grouped = c.cmd === "XREADGROUP";
  let i = 0,
    ms: number | undefined,
    count = Infinity,
    noack = false,
    name = "",
    owner = "";
  if (grouped) {
    keyword(c, i++, "GROUP");
    name = id(c.arg(i++));
    owner = id(c.arg(i++));
  }
  while (i < c.argc && c.upper(i) !== "STREAMS") {
    const opt = c.upper(i++);
    if (opt === "COUNT") count = number(c, i++, 1);
    else if (opt === "BLOCK") ms = number(c, i++, 0, 2147483647);
    else if (grouped && opt === "NOACK") noack = true;
    else throw Errors.syntax();
  }
  keyword(c, i++, "STREAMS");
  const n = (c.argc - i) / 2;
  if (!Number.isInteger(n) || !n) throw Errors.syntax();
  const keys = c.args.slice(i + 1, i + 1 + n);
  const starts = keys.map((key, j) => {
    const v = c.str(i + n + j);
    if (!grouped && v === "$") return readStream(c, key)?.last ?? "0-0";
    if ((grouped && v === ">") || (!grouped && v === "+")) return v;
    return parse(v);
  });
  return c.wait(keys, ms, (t) => {
    const out: [Reply, Reply][] = [];
    const changes: [Uint8Array, Stream][] = [];
    keys.forEach((key, j) => {
      const x = readStream(c, key, t),
        from = starts[j]!;
      if (!x) {
        if (grouped) noGroup();
        return;
      }
      const g = grouped ? group(x, name) : null;
      const history = g && from !== ">";
      let rows: Reply[] = [];
      if (g && history) {
        const u = consumer(g, owner, t);
        const entries = new Map(x.entries);
        for (const p of g.pending
          .filter((v) => v.owner === owner && cmp(v.key, from) > 0)
          .sort((a, b) => cmp(a.key, b.key))
          .slice(0, count)) {
          p.time = t;
          p.count++;
          u.active = t;
          const f = entries.get(p.key);
          rows.push(f ? item([p.key, f]) : R.array([R.bulk(p.key), R.nullReply()]));
        }
        changes.push([key, x]);
      } else {
        const start = g ? g.last : from;
        const entries =
          from === "+"
            ? x.entries.slice(-1)
            : x.entries.filter(([k]) => cmp(k, start) > 0).slice(0, count);
        if (g && entries.length) {
          const u = consumer(g, owner, t);
          u.active = t;
          const pending = new Set(g.pending.map((p) => p.key));
          for (const [k] of entries) {
            g.last = k;
            if (g.read != null) g.read++;
            if (!noack && !pending.has(k)) g.pending.push({ key: k, owner, time: t, count: 1 });
          }
          changes.push([key, x]);
        }
        rows = entries.map(item);
      }
      if (rows.length || history) out.push([R.bulk(key), R.array(rows)]);
    });
    if (changes.length)
      c.storage.withTransaction(() => {
        for (const [k, v] of changes) save(c, k, v, t);
      });
    return out.length ? R.map(out) : null;
  });
}

export function pending(c: C) {
  const k = c.arg(0),
    x = readStream(c, k),
    ack = c.cmd === "XACK";
  if (!x) {
    if (ack) return R.int(0);
    return noGroup();
  }
  const g = x.groups.find((v) => v.name === id(c.arg(1)));
  if (!g) {
    if (ack) return R.int(0);
    return noGroup();
  }
  const a = g.pending.sort((p, q) => cmp(p.key, q.key)),
    t = c.nowMs;
  if (ack) {
    const ids = new Set(c.args.slice(3).map((v) => parse(id(v))));
    g.pending = a.filter((p) => !ids.has(p.key));
    if (a.length !== g.pending.length) save(c, k, x);
    return R.int(a.length - g.pending.length);
  }
  if (c.cmd === "XPENDING") {
    if (c.argc === 2) {
      const owners = new Map<string, number>();
      for (const p of a) owners.set(p.owner, (owners.get(p.owner) ?? 0) + 1);
      return R.array([
        R.int(a.length),
        R.bulk(a[0]?.key ?? null),
        R.bulk(a.at(-1)?.key ?? null),
        a.length
          ? R.array(
              [...owners]
                .sort(([a], [b]) => (a < b ? -1 : 1))
                .map(([name, n]) => R.array([bulk(name), R.bulk(String(n))])),
            )
          : R.nullReply(),
      ]);
    }
    let i = 2,
      idle = 0;
    if (c.upper(i) === "IDLE") {
      idle = number(c, ++i, 0);
      i++;
    }
    const lo = bound(c.str(i++), true),
      hi = bound(c.str(i++), false),
      count = number(c, i++, 0);
    const owner = i < c.argc ? id(c.arg(i++)) : undefined;
    if (i !== c.argc) throw Errors.syntax();
    return R.array(
      a
        .filter(
          (p) =>
            lo(p.key) && hi(p.key) && t - p.time >= idle && (owner === undefined || owner === p.owner),
        )
        .slice(0, count)
        .map((p) =>
          R.array([R.bulk(p.key), bulk(p.owner), R.int(Math.max(0, t - p.time)), R.int(p.count)]),
        ),
    );
  }
  const auto = c.cmd === "XAUTOCLAIM",
    owner = id(c.arg(2)),
    idle = number(c, 3);
  let i = 4,
    limit = 100,
    just = false,
    force = false,
    time = t,
    retry: number | undefined;
  const ids: string[] = [];
  const start = auto ? parse(c.str(i++)) : "0-0";
  if (!auto) while (i < c.argc && /^\d/.test(c.str(i))) ids.push(parse(c.str(i++)));
  if (!auto && !ids.length) throw Errors.syntax();
  while (i < c.argc) {
    const opt = c.upper(i++);
    if (opt === "JUSTID") just = true;
    else if (auto && opt === "COUNT") limit = number(c, i++, 1);
    else if (auto) throw Errors.syntax();
    else if (opt === "IDLE") time = t - number(c, i++, 0);
    else if (opt === "TIME") time = number(c, i++, 0);
    else if (opt === "RETRYCOUNT") retry = number(c, i++, 0);
    else if (opt === "FORCE") force = true;
    else if (opt === "LASTID") {
      const last = parse(c.str(i++));
      if (cmp(last, g.last) > 0) g.last = last;
    } else throw Errors.syntax();
  }
  const entries = new Map(x.entries),
    pel = new Map(a.map((v) => [v.key, v])),
    claimed: Reply[] = [],
    deleted: Reply[] = [];
  const candidates = auto ? a.filter((p) => cmp(p.key, start) >= 0).map((p) => p.key) : ids;
  const u = consumer(g, owner, t);
  let next = "0-0",
    attempts = 0;
  for (const key of candidates) {
    if (auto && (claimed.length >= limit || attempts++ >= limit * 10)) {
      next = key;
      break;
    }
    const p = pel.get(key),
      f = entries.get(key);
    if (!f) {
      if (pel.delete(key)) deleted.push(R.bulk(key));
      continue;
    }
    if (p ? t - p.time < idle : !force) continue;
    pel.set(key, { key, owner, time, count: retry ?? (p ? p.count + Number(!just) : 1) });
    claimed.push(just ? R.bulk(key) : item([key, f]));
    u.active = t;
  }
  g.pending = [...pel.values()];
  save(c, k, x);
  return auto ? R.array([R.bulk(next), R.array(claimed), R.array(deleted)]) : R.array(claimed);
}

export function info(c: C) {
  const mode = keyword(c, 0, "STREAM", "GROUPS", "CONSUMERS"),
    x = readStream(c, c.arg(1));
  if (!x) fail("no such key");
  const t = c.nowMs;
  function users(g: Group) {
    return R.array(
      g.consumers.map((u) =>
        map({
          name: bulk(u.name),
          pending: R.int(g.pending.filter((p) => p.owner === u.name).length),
          idle: R.int(t - u.seen),
          inactive: R.int(u.active === null ? -1 : t - u.active),
        }),
      ),
    );
  }
  if (mode === "CONSUMERS") return users(group(x, id(c.arg(2))));
  const groups = R.array(
    x.groups.map((g) =>
      map({
        name: bulk(g.name),
        consumers: R.int(g.consumers.length),
        pending: R.int(g.pending.length),
        "last-delivered-id": R.bulk(g.last),
        "entries-read": g.read === null ? R.nullReply() : R.int(g.read),
        lag: R.int(x.entries.filter(([k]) => cmp(k, g.last) > 0).length),
      }),
    ),
  );
  if (mode === "GROUPS") return groups;
  const full = c.argc > 2 && keyword(c, 2, "FULL");
  if (c.argc > 3) keyword(c, 3, "COUNT");
  const count = c.argc > 3 ? number(c, 4, 0) : 10;
  const entries = x.entries,
    first = entries[0],
    last = entries.at(-1);
  return map({
    length: R.int(entries.length),
    "radix-tree-keys": R.int(+!!first),
    "radix-tree-nodes": R.int(1 + Number(!!first)),
    "last-generated-id": R.bulk(x.last),
    "max-deleted-entry-id": R.bulk(x.deleted),
    "entries-added": R.int(x.added),
    "recorded-first-entry-id": R.bulk(first?.[0] ?? "0-0"),
    ...(full
      ? { groups, entries: R.array(entries.slice(0, count || Infinity).map(item)) }
      : {
          groups: R.int(x.groups.length),
          "first-entry": first ? item(first) : R.nullReply(),
          "last-entry": last ? item(last) : R.nullReply(),
        }),
  });
}
