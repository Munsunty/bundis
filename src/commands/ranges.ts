import type { CommandContext as C } from "../engine/context";
import { Errors, RespError } from "../engine/errors";
import { R } from "../resp/types";

import { number, replaceZ, sample } from "./shared";
import { scored } from "./collections";

export function zextra(c: C) {
  const k = c.arg(0),
    s = c.storage,
    t = c.nowMs;
  switch (c.cmd) {
    case "ZINCRBY":
      return R.double(s.zIncr(k, c.float(1), c.arg(2), t)!);
    case "ZMSCORE":
      return R.array(
        c.args.slice(2).map((m) => {
          const v = s.zScore(k, m, t);
          return v === null ? R.nullReply() : R.double(v);
        }),
      );
    case "ZRANDMEMBER": {
      const pairs = s.zRangeByRank(k, 0, -1, false, t);
      if (c.argc === 1) return R.bulk(sample(pairs, 1)[0]?.[0] ?? null);
      if (c.argc > 3 || (c.argc === 3 && c.upper(2) !== "WITHSCORES")) throw Errors.syntax();
      return scored(sample(pairs, number(c, 1)), c.argc === 3);
    }
    default: {
      if (c.argc > 3 || (c.argc === 3 && c.upper(2) !== "WITHSCORE")) throw Errors.syntax();
      const rank = s.zRank(k, c.arg(1), t);
      if (rank === null) return R.nullReply();
      const value = R.int(c.cmd === "ZREVRANK" ? s.zCard(k, t) - rank - 1 : rank);
      return c.argc === 2 ? value : R.array([value, R.double(s.zScore(k, c.arg(1), t)!)]);
    }
  }
}
function lex(bound: Uint8Array, lower: boolean) {
  const prefix = bound[0];
  if ((prefix === 43 || prefix === 45) && bound.length === 1)
    return () => (lower ? prefix === 45 : prefix === 43);
  if (prefix !== 40 && prefix !== 91)
    throw new RespError("ERR", "min or max not valid string range item");
  return (m: Uint8Array) => {
    const cmp = Buffer.compare(m, bound.subarray(1));
    return cmp === 0 ? prefix === 91 : lower ? cmp > 0 : cmp < 0;
  };
}
function score(str: string, lower: boolean) {
  const exclusive = str.startsWith("(");
  const text = (exclusive ? str.slice(1) : str).toLowerCase();
  const v = text === "-inf" ? -Infinity : text === "+inf" || text === "inf" ? Infinity : Number(text);
  if (!text || Number.isNaN(v)) throw Errors.notFloat();
  return (x: number) => (x === v ? !exclusive : lower ? x > v : x < v);
}
export function sortedRange(c: C) {
  const { cmd, storage: s, nowMs: t } = c;
  const store = cmd === "ZRANGESTORE",
    remove = cmd.startsWith("ZREM"),
    generic = store || cmd === "ZRANGE";
  const k = c.arg(+store),
    a = 1 + Number(store),
    b = a + 1;
  let mode =
    cmd.endsWith("LEX") || cmd === "ZLEXCOUNT"
      ? "BYLEX"
      : cmd.endsWith("SCORE") || cmd === "ZCOUNT"
        ? "BYSCORE"
        : "RANK";
  let rev = cmd.startsWith("ZREV"),
    scores = false,
    limit: number | undefined,
    offset = 0;
  for (let i = b + 1; i < c.argc;) {
    const opt = c.upper(i++);
    if (generic && (opt === "BYLEX" || opt === "BYSCORE") && mode === "RANK") mode = opt;
    else if (generic && opt === "REV") rev = true;
    else if (opt === "WITHSCORES" && !store) scores = true;
    else if (opt === "LIMIT") {
      offset = number(c, i++);
      limit = number(c, i++);
    } else throw Errors.syntax();
  }
  if ((mode === "BYLEX" && scores) || (mode === "RANK" && limit !== undefined)) throw Errors.syntax();
  let rows: [Uint8Array, number][];
  if (mode === "RANK") rows = s.zRangeByRank(k, number(c, a), number(c, b), rev, t);
  else {
    const lo = rev ? b : a,
      hi = rev ? a : b;
    rows = s.zRangeByRank(k, 0, -1, rev, t);
    if (mode === "BYLEX") {
      const min = lex(c.arg(lo), true),
        max = lex(c.arg(hi), false);
      rows = rows.filter(([m]) => min(m) && max(m));
    } else {
      const min = score(c.str(lo), true),
        max = score(c.str(hi), false);
      rows = rows.filter(([, v]) => min(v) && max(v));
    }
    if (limit !== undefined)
      rows = offset < 0 ? [] : rows.slice(offset, limit < 0 ? undefined : offset + limit);
  }
  if (remove)
    return R.int(
      rows.length
        ? s.zRem(
            k,
            rows.map(([m]) => m),
            t,
          )
        : 0,
    );
  if (store) return replaceZ(c, c.arg(0), rows);
  if (cmd.endsWith("COUNT")) return R.int(rows.length);
  return scored(rows, scores);
}
