import type { CommandContext as C } from "../engine/context";
import { R } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { number, fail, keyword, replaceList, bytes } from "./shared";
export function sort(c: C) {
  const { storage: s, nowMs: t } = c,
    k = c.arg(0);
  let by: string | undefined,
    desc = false,
    alpha = false,
    start = 0,
    count = -1,
    dest: Uint8Array | undefined;
  const gets: string[] = [];
  for (let i = 1; i < c.argc; i++) {
    switch (keyword(c, i, "BY", "GET", "LIMIT", "DESC", "ASC", "ALPHA", "STORE")) {
      case "BY":
        by = id(c.arg(++i));
        break;
      case "GET":
        gets.push(id(c.arg(++i)));
        break;
      case "LIMIT":
        start = Math.max(0, number(c, ++i));
        count = number(c, ++i);
        break;
      case "DESC":
        desc = true;
        break;
      case "ASC":
        desc = false;
        break;
      case "ALPHA":
        alpha = true;
        break;
      case "STORE":
        dest = c.arg(++i);
        break;
    }
  }
  function lookup(pattern: string, v: Uint8Array) {
    if (pattern === "#") return v;
    if (!pattern.includes("*")) return null;
    const [name, field] = pattern.split("->");
    const key = bytes(name!.replace("*", () => id(v))),
      type = s.typeOf(key, t);
    return field === undefined
      ? type === "string"
        ? s.kvGet(key, t)
        : null
      : type === "hash"
        ? s.hGet(key, bytes(field), t)
        : null;
  }
  const type = s.typeOf(k, t);
  const a =
    type === "zset"
      ? s.zRangeByRank(k, 0, -1, false, t).map((p) => p[0])
      : type === "set"
        ? s.sMembers(k, t)
        : s.lRange(k, 0, -1, t);
  const items = a.map((v) => {
    const value = by === undefined ? v : lookup(by, v);
    const n = alpha || !value ? 0 : Number(Buffer.from(value).toString());
    if (Number.isNaN(n)) fail("One or more scores can't be converted into double");
    return { v, n, value: value ?? new Uint8Array() };
  });
  if (by === undefined || by.includes("*"))
    items.sort(
      (x, y) => (alpha ? Buffer.compare(x.value, y.value) : x.n - y.n) || Buffer.compare(x.v, y.v),
    );
  if (desc) items.reverse();
  const out = items
    .slice(start, count < 0 ? undefined : start + count)
    .flatMap(({ v }) => (gets.length ? gets.map((p) => lookup(p, v)) : [v]));
  return dest
    ? replaceList(
        c,
        dest,
        out.map((v) => v ?? new Uint8Array()),
        false,
      )
    : R.array(out.map((v) => R.bulk(v)));
}
