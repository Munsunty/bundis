import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R, type Reply } from "../resp/types";

import { number, fail, keyword, range } from "./shared";
const MAX = 512 * 1024 * 1024;
function expand(input: Uint8Array, length: number) {
  if (length > MAX) fail("string exceeds maximum allowed size");
  const out = new Uint8Array(Math.max(input.length, length));
  out.set(input);
  return out;
}
const bit = (a: Uint8Array, i: number) => ((a[Math.floor(i / 8)] ?? 0) >> (7 - (i % 8))) & 1;
function put(a: Uint8Array, i: number, v: number) {
  const index = Math.floor(i / 8),
    mask = 128 >> (i % 8);
  a[index] = v ? a[index]! | mask : a[index]! & ~mask;
}
export function binary(c: C) {
  const { storage: s, nowMs: t, cmd } = c,
    k = c.arg(0),
    old = s.kvGet(k, t),
    a = old ?? new Uint8Array();
  const write = (v: Uint8Array) => s.kvSet(k, v, t, { keepTtl: true });
  switch (cmd) {
    case "SUBSTR":
    case "GETRANGE":
      return R.bulk(range(a, number(c, 1), number(c, 2)));
    case "SETRANGE": {
      const i = number(c, 1, 0, MAX - 1),
        v = c.arg(2);
      if (!v.length) return R.int(a.length);
      const b = expand(a, i + v.length);
      b.set(v, i);
      write(b);
      return R.int(b.length);
    }
    case "SETBIT":
    case "GETBIT": {
      const i = number(c, 1, 0, MAX * 8 - 1);
      if (cmd === "SETBIT") {
        const v = number(c, 2, 0, 1),
          b = expand(a, Math.ceil((i + 1) / 8));
        put(b, i, v);
        write(b);
      }
      return R.int(bit(a, i));
    }
    case "BITFIELD": {
      let b: Uint8Array = a,
        overflow = "WRAP";
      const out: Reply[] = [];
      for (let i = 1; i < c.argc;) {
        const op = keyword(c, i++, "OVERFLOW", "GET", "SET", "INCRBY");
        if (op === "OVERFLOW") {
          overflow = keyword(c, i++, "WRAP", "SAT", "FAIL");
          continue;
        }
        const enc = c.str(i++),
          signed = enc.startsWith("i"),
          width = Number(enc.slice(1));
        if (!/^[ui][1-9]\d?$/.test(enc) || width > (signed ? 64 : 63)) fail("Invalid bitfield type");
        const offset = c.str(i++);
        if (!/^#?\d+$/.test(offset)) throw Errors.notInt();
        const start = offset.startsWith("#") ? Number(offset.slice(1)) * width : Number(offset);
        if (start + width > MAX * 8) throw Errors.notInt();
        const cast = (n: bigint) => (signed ? BigInt.asIntN(width, n) : BigInt.asUintN(width, n));
        let cur = 0n;
        for (let j = 0; j < width; j++) cur = (cur << 1n) | BigInt(bit(b, start + j));
        cur = cast(cur);
        if (op === "GET") {
          out.push(R.int(cur));
          continue;
        }
        const want = c.int(i++) + (op === "INCRBY" ? cur : 0n);
        let v = cast(want);
        if (v !== want) {
          if (overflow === "FAIL") {
            out.push(R.nullReply());
            continue;
          }
          if (overflow === "SAT") {
            const edge = 1n << BigInt(width - Number(signed));
            v = want < 0 ? (signed ? -edge : 0n) : edge - 1n;
          }
        }
        const len = Math.ceil((start + width) / 8);
        if (b === a || b.length < len) b = expand(b, len);
        for (let j = 0; j < width; j++) put(b, start + width - 1 - j, Number((v >> BigInt(j)) & 1n));
        out.push(R.int(op === "SET" ? cur : v));
      }
      if (b !== a) write(b);
      return R.array(out);
    }
    default: {
      const pos = cmd === "BITPOS",
        base = pos ? 2 : 1,
        find = pos ? number(c, 1, 0, 1) : 1;
      const n = c.argc - base;
      if (n > 3 || (!pos && n === 1)) throw Errors.syntax();
      const size = n === 3 && keyword(c, base + 2, "BIT", "BYTE") === "BIT" ? 1 : 8;
      const len = (a.length * 8) / size;
      const adjust = (i: number) => (i < 0 ? Math.max(len + i, 0) : i);
      const first = n ? adjust(number(c, base)) * size : 0;
      const end = (n > 1 ? Math.min(len, adjust(number(c, base + 1)) + 1) : len) * size;
      if (pos && old === null) return R.int(find ? -1 : 0);
      let sum = 0;
      for (let i = first; i < end; i++) {
        if (bit(a, i) !== find) continue;
        if (pos) return R.int(i);
        sum++;
      }
      return R.int(pos ? (find === 0 && n < 2 && first < end ? end : -1) : sum);
    }
  }
}
export function bitop(c: C) {
  const op = keyword(c, 0, "AND", "OR", "NOT", "XOR", "DIFF", "DIFF1", "ANDOR", "ONE");
  const all = c.args.slice(3).map((k) => c.storage.kvGet(k, c.nowMs) ?? new Uint8Array());
  if (op === "NOT" && all.length !== 1) fail("BITOP NOT must be called with a single source key");
  const out = new Uint8Array(all.reduce((n, v) => Math.max(n, v.length), 0));
  for (let i = 0; i < out.length; i++) {
    const first = all[0]![i] ?? 0;
    let and = first,
      xor = first,
      others = 0,
      seen = first,
      multi = 0;
    for (let j = 1; j < all.length; j++) {
      const v = all[j]![i] ?? 0;
      and &= v;
      xor ^= v;
      others |= v;
      multi |= seen & v;
      seen |= v;
    }
    out[i] =
      op === "NOT"
        ? ~first
        : op === "AND"
          ? and
          : op === "OR"
            ? seen
            : op === "XOR"
              ? xor
              : op === "DIFF"
                ? first & ~others
                : op === "DIFF1"
                  ? others & ~first
                  : op === "ANDOR"
                    ? first & others
                    : seen & ~multi;
  }
  if (out.length) c.storage.kvSet(c.arg(1), out, c.nowMs);
  else c.storage.del([c.arg(1)], c.nowMs);
  return R.int(out.length);
}
export function lcs(c: C) {
  const a = c.storage.kvGet(c.arg(0), c.nowMs) ?? [],
    b = c.storage.kvGet(c.arg(1), c.nowMs) ?? [];
  let idx = false,
    len = false,
    withLen = false,
    min = 0;
  for (let i = 2; i < c.argc; i++) {
    switch (keyword(c, i, "IDX", "LEN", "WITHMATCHLEN", "MINMATCHLEN")) {
      case "IDX":
        idx = true;
        break;
      case "LEN":
        len = true;
        break;
      case "WITHMATCHLEN":
        withLen = true;
        break;
      case "MINMATCHLEN":
        min = number(c, ++i);
        break;
    }
  }
  if (idx && len) throw Errors.syntax();
  const cols = b.length + 1,
    cells = cols * (a.length + 1);
  if (cells > 16 * 1024 * 1024) fail("Insufficient memory, transient memory for LCS exceeds limit");
  const dp = new Uint32Array(cells);
  for (let i = 1; i <= a.length; i++)
    for (let j = 1; j <= b.length; j++) {
      const p = i * cols + j;
      dp[p] = a[i - 1] === b[j - 1] ? 1 + dp[p - cols - 1]! : Math.max(dp[p - cols]!, dp[p - 1]!);
    }
  const size = dp[cells - 1]!;
  if (len) return R.int(size);
  const out = new Uint8Array(size),
    matches: Reply[] = [];
  let i = a.length,
    j = b.length,
    p = size;
  while (i && j) {
    if (a[i - 1] !== b[j - 1]) {
      if (dp[(i - 1) * cols + j]! > dp[i * cols + j - 1]!) i--;
      else j--;
      continue;
    }
    const x = i,
      y = j;
    while (i && j && a[i - 1] === b[j - 1]) {
      out[--p] = a[--i]!;
      j--;
    }
    if (idx && x - i >= min) {
      const row = [R.array([R.int(i), R.int(x - 1)]), R.array([R.int(j), R.int(y - 1)])];
      if (withLen) row.push(R.int(x - i));
      matches.push(R.array(row));
    }
  }
  return idx
    ? R.map([
        [R.bulk("matches"), R.array(matches)],
        [R.bulk("len"), R.int(size)],
      ])
    : R.bulk(out);
}
