import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { expiry, fail } from "./shared";

// Redis 8.8 INCREX: `client.increx()` from Bun 1.5, `send()` before. Compute
// the whole change before writing, including when the worker is buffering.
export function increx(c: C) {
  let floating = false,
    by: number | undefined,
    lo: number | undefined,
    hi: number | undefined;
  let saturate = false,
    enx = false,
    at: number | null | undefined;
  for (let i = 1; i < c.argc;) {
    const opt = c.upper(i++);
    switch (opt) {
      case "BYINT":
      case "BYFLOAT":
        if (by !== undefined) throw Errors.syntax();
        floating = opt === "BYFLOAT";
        by = i++;
        break;
      case "LBOUND":
        if (lo !== undefined) throw Errors.syntax();
        lo = i++;
        break;
      case "UBOUND":
        if (hi !== undefined) throw Errors.syntax();
        hi = i++;
        break;
      case "SATURATE":
        saturate = true;
        break;
      case "ENX":
        enx = true;
        break;
      case "PERSIST":
        if (at !== undefined) throw Errors.syntax();
        at = null;
        break;
      default:
        if (at !== undefined) throw Errors.syntax();
        at = expiry(c, i - 1);
        i++;
    }
  }
  if (enx && at == null) throw Errors.syntax();
  const k = c.arg(0),
    s = c.storage,
    t = c.nowMs;
  const min = -(1n << 63n),
    max = -min - 1n;
  return s.withTransaction(() => {
    const value = s.kvGet(k, t);
    const raw = value === null ? "0" : id(value);
    const preserve = at === undefined || (enx && s.pttl(k, t) >= 0);
    function update(v: number | bigint) {
      s.kvSet(k, Buffer.from(String(v)), t, preserve ? { keepTtl: true } : { expireAtMs: at });
    }
    if (floating) {
      const lower = lo === undefined ? -Number.MAX_VALUE : c.float(lo),
        upper = hi === undefined ? Number.MAX_VALUE : c.float(hi);
      const delta = by === undefined ? 1 : c.float(by);
      if (lower > upper) fail("LBOUND must be less than or equal to UBOUND");
      const prev = Number(raw);
      if (!raw.length || !Number.isFinite(prev)) throw Errors.notFloat();
      let next = prev + delta;
      if (!Number.isFinite(next)) fail("increment would produce NaN or Infinity");
      const outside = next < lower || next > upper;
      if (outside && !saturate) return R.array([R.double(prev), R.double(0)]);
      next = Math.min(upper, Math.max(lower, next));
      const used = outside ? next - prev : delta;
      if (!Number.isFinite(used)) throw Errors.notFloat();
      update(next);
      return R.array([R.double(next), R.double(used)]);
    }
    const lower = lo === undefined ? min : c.int(lo),
      upper = hi === undefined ? max : c.int(hi);
    const delta = by === undefined ? 1n : c.int(by);
    if (lower > upper) fail("LBOUND must be less than or equal to UBOUND");
    if (raw.length > 20 || !/^(0|-?[1-9]\d*)$/.test(raw)) throw Errors.notInt();
    const prev = BigInt(raw);
    if (prev < min || prev > max) throw Errors.notInt();
    let next = prev + delta;
    if (next < lower || next > upper) {
      if (!saturate) return R.array([R.int(prev), R.int(0)]);
      next = next < lower ? lower : upper;
    }
    const used = next - prev;
    if (used < min || used > max) fail("increment would overflow");
    update(next);
    return R.array([R.int(next), R.int(used)]);
  });
}
