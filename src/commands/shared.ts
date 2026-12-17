import type { CommandContext as C } from "../engine/context";
import { Errors, RespError } from "../engine/errors";
import { R } from "../resp/types";

export function fail(msg: string): never {
  throw new RespError("ERR", msg);
}
export function number(c: C, i: number, min = Number.MIN_SAFE_INTEGER, max = Number.MAX_SAFE_INTEGER) {
  const v = Number(c.int(i));
  if (v < min || v > max) throw Errors.notInt();
  return v;
}
export function keyword(c: C, i: number, ...valid: string[]) {
  const opt = c.upper(i);
  if (!valid.includes(opt)) throw Errors.syntax();
  return opt;
}
export const array = (items: Uint8Array[]) => R.array(items.map((x) => R.bulk(x)));
export const eq = (a: Uint8Array, b: Uint8Array) => Buffer.compare(a, b) === 0;
export const bytes = (s: string) => Buffer.from(s, "latin1");
export function range<T extends Uint8Array | unknown[]>(a: T, start: number, end: number) {
  return a.slice(start, end < 0 ? Math.max(0, a.length + end + 1) : end + 1) as T;
}
export function sample<T>(items: T[], count: number): T[] {
  if (!items.length) return [];
  if (count < 0) {
    if (count < -1000000) throw Errors.notInt();
    return Array.from({ length: -count }, () => items[Math.floor(Math.random() * items.length)]!);
  }
  const n = Math.min(count, items.length);
  for (let i = 0; i < n; i++) {
    const j = i + Math.floor(Math.random() * (items.length - i));
    [items[i], items[j]] = [items[j]!, items[i]!];
  }
  return items.slice(0, n);
}
export function expiry(c: C, i: number) {
  const mode = keyword(c, i, "EX", "EXAT", "PX", "PXAT");
  const v = number(c, i + 1, 0);
  const at = v * (mode.startsWith("P") ? 1 : 1000) + (mode.endsWith("AT") ? 0 : c.nowMs);
  if (!v || !Number.isSafeInteger(at)) throw Errors.invalidExpire(c.cmd.toLowerCase());
  return at;
}
export function replaceList(c: C, key: Uint8Array, items: Uint8Array[], preserve: boolean) {
  const s = c.storage,
    now = c.nowMs;
  const ttl = preserve ? s.pttl(key, now) : -1;
  s.withTransaction(() => {
    s.del([key], now);
    if (items.length) {
      s.rPush(key, items, now);
      if (ttl >= 0) s.expireSet(key, now + ttl, now);
    }
  });
  return R.int(items.length);
}
export function replaceZ(c: C, key: Uint8Array, items: [Uint8Array, number][]) {
  const s = c.storage,
    now = c.nowMs;
  if (items.some((x) => Number.isNaN(x[1]))) fail("resulting score is not a number (NaN)");
  s.withTransaction(() => {
    s.del([key], now);
    if (items.length)
      s.zAdd(
        key,
        items.map(([m, v]) => [v, m]),
        now,
      );
  });
  return R.int(items.length);
}
export function deadline(c: C, k: Uint8Array, f: Uint8Array, at: number | null) {
  if (at !== null && at <= c.nowMs) {
    c.storage.hDel(k, [f], c.nowMs);
    return;
  }
  c.storage.setFieldTime(k, f, at, c.nowMs);
  if (at !== null) c.server.nextFieldExpiry = Math.min(at, c.server.nextFieldExpiry);
}
