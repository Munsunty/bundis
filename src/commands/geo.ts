import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R } from "../resp/types";

import { fail, keyword, number, replaceZ } from "./shared";
type Point = [number, number];
const bound = 85.05112878,
  scale = 2 ** 26;
function point(c: C, i: number): Point {
  const x = c.float(i),
    y = c.float(i + 1);
  if (Math.abs(x) > 180 || Math.abs(y) > bound) fail("invalid longitude,latitude pair");
  return [x, y];
}
// Redis GEO scores interleave 26 longitude and latitude bits.
function encode([x, y]: Point, lat = bound) {
  // The last cell includes the upper boundary. Do not wrap 180° to -180°.
  const a = Math.min(scale - 1, Math.floor(((x + 180) / 360) * scale)),
    b = Math.min(scale - 1, Math.floor(((y + lat) / (2 * lat)) * scale));
  let v = 0;
  for (let i = 25; i >= 0; i--) v = 4 * v + 2 * ((a >> i) & 1) + ((b >> i) & 1);
  return v;
}
function decode(n: number): Point {
  let x = 0,
    y = 0;
  for (let i = 0; i < 26; i++) {
    y += (n & 1) * 2 ** i;
    x += ((n >> 1) & 1) * 2 ** i;
    n = Math.floor(n / 4);
  }
  // Compute the cell edges first to match Redis floating-point rounding.
  const midpoint = (i: number, max: number) =>
    ((i / scale) * (2 * max) - max + (((i + 1) / scale) * (2 * max) - max)) / 2;
  return [midpoint(x, 180), midpoint(y, bound)];
}
function hash(p: Point) {
  const code = encode(p, 90);
  let result = "";
  for (let i = 47; i > 0; i -= 5)
    result += "0123456789bcdefghjkmnpqrstuvwxyz"[Math.floor(code / 2 ** i) & 31];
  return result + "0";
}
function distance([x, y]: Point, [u, v]: Point) {
  const rad = Math.PI / 180;
  const h =
    Math.sin(((v - y) * rad) / 2) ** 2 +
    Math.cos(y * rad) * Math.cos(v * rad) * Math.sin(((u - x) * rad) / 2) ** 2;
  return 2 * 6372797.560856 * Math.asin(Math.sqrt(Math.min(1, h)));
}
function unit(c: C, i: number) {
  return ({ M: 1, KM: 1000, MI: 1609.34, FT: 0.3048 } as Record<string, number>)[
    keyword(c, i, "M", "KM", "MI", "FT")
  ]!;
}
const coords = (p: Point) => R.array(p.map(R.double));
export function geo(c: C) {
  const { cmd, storage: s, nowMs: t } = c,
    store = cmd === "GEOSEARCHSTORE",
    k = c.arg(+store);
  const lookup = (m: Uint8Array) => {
    const v = s.zScore(k, m, t);
    return v === null ? null : decode(v);
  };
  if (cmd === "GEOADD") {
    let i = 1,
      mode: "NX" | "XX" | undefined,
      ch = false;
    while (i < c.argc) {
      const opt = c.upper(i);
      if (opt === "CH") ch = true;
      else if (opt === "NX" || opt === "XX") {
        if (mode && mode !== opt) throw Errors.syntax();
        mode = opt;
      } else break;
      i++;
    }
    if (i === c.argc || (c.argc - i) % 3) throw Errors.syntax();
    const a: [number, Uint8Array][] = [];
    for (; i < c.argc; i += 3) a.push([encode(point(c, i)), c.arg(i + 2)]);
    return R.int(s.zAdd(k, a, t, { mode, ch }));
  }
  if (cmd === "GEODIST") {
    if (c.argc > 4) throw Errors.syntax();
    const u = c.argc === 4 ? unit(c, 3) : 1;
    const a = lookup(c.arg(1)),
      b = lookup(c.arg(2));
    return R.bulk(a && b ? (distance(a, b) / u).toFixed(4) : null);
  }
  if (cmd === "GEOHASH" || cmd === "GEOPOS")
    return R.array(
      c.args.slice(2).map((m) => {
        const p = lookup(m);
        return !p ? R.nullReply() : cmd === "GEOHASH" ? R.bulk(hash(p)) : coords(p);
      }),
    );
  let center: Point | undefined,
    box = false,
    width = 0,
    height = 0,
    u = 0,
    order = 0,
    limit = 0,
    coord = false,
    dist = false,
    score = false,
    storeDist = false,
    any = false;
  for (let i = 1 + Number(store); i < c.argc;) {
    const opt = c.upper(i++);
    switch (opt) {
      case "FROMMEMBER": {
        if (center) throw Errors.syntax();
        const p = lookup(c.arg(i++));
        if (!p) fail("could not decode requested zset member");
        center = p;
        break;
      }
      case "FROMLONLAT":
        if (center) throw Errors.syntax();
        center = point(c, i);
        i += 2;
        break;
      case "BYRADIUS":
      case "BYBOX":
        if (u) throw Errors.syntax();
        box = opt === "BYBOX";
        width = c.float(i++);
        height = box ? c.float(i++) : 0;
        u = unit(c, i++);
        if (width < 0 || height < 0) throw Errors.syntax();
        break;
      case "COUNT":
        limit = number(c, i++, 1);
        break;
      case "ANY":
        any = true;
        break;
      case "ASC":
        order = 1;
        break;
      case "DESC":
        order = -1;
        break;
      case "WITHDIST":
        dist = true;
        break;
      case "WITHCOORD":
        coord = true;
        break;
      case "WITHHASH":
        score = true;
        break;
      case "STOREDIST":
        storeDist = true;
        break;
      default:
        throw Errors.syntax();
    }
  }
  if (!center || !u || (store && (dist || coord || score)) || (!store && storeDist) || (!limit && any))
    throw Errors.syntax();
  const found: { m: Uint8Array; p: Point; v: number; d: number }[] = [];
  for (const [m, v] of s.zRangeByRank(k, 0, -1, false, t)) {
    const p = decode(v),
      d = distance(center, p) / u;
    if (
      box
        ? distance([center[0], p[1]], p) > (width * u) / 2 ||
          distance([p[0], center[1]], p) > (height * u) / 2
        : d > width
    )
      continue;
    found.push({ m, p, d, v });
    if (any && limit === found.length) break;
  }
  if (order || (limit && !any)) found.sort((a, b) => (order || 1) * (a.d - b.d));
  if (limit && found.length > limit) found.length = limit;
  if (store)
    return replaceZ(
      c,
      c.arg(0),
      found.map(({ m, v, d }) => [m, storeDist ? d : v]),
    );
  return R.array(
    found.map(({ m, p, v, d }) => {
      const row = [R.bulk(m)];
      if (dist) row.push(R.bulk(d.toFixed(4)));
      if (score) row.push(R.int(v));
      if (coord) row.push(coords(p));
      return row.length === 1 ? row[0]! : R.array(row);
    }),
  );
}
