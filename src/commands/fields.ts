import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R } from "../resp/types";

import { sample, number, expiry, deadline } from "./shared";
export function randomField(c: C) {
  const all = c.storage.hGetAll(c.arg(0), c.nowMs);
  if (c.argc === 1) return R.bulk(sample(all, 1)[0]?.[0] ?? null);
  if (c.argc > 3 || (c.argc === 3 && c.upper(2) !== "WITHVALUES")) throw Errors.syntax();
  return R.array(
    sample(all, number(c, 1)).map(([k, v]) =>
      c.argc === 3 ? R.array([R.bulk(k), R.bulk(v)]) : R.bulk(k),
    ),
  );
}
export function fields(c: C) {
  const cmd = c.cmd,
    k = c.arg(0),
    s = c.storage,
    t = c.nowMs;
  const set = cmd === "HSETEX",
    get = cmd === "HGETEX",
    del = cmd === "HGETDEL";
  const relative = cmd === "HTTL" || cmd === "HPTTL";
  const read = relative || cmd.endsWith("TIME");
  const unit = cmd.startsWith("HP") ? 1 : 1000;
  let i = 1,
    at: number | null | undefined,
    mode = "",
    keep = false;
  if (set || get) {
    while (i < c.argc && c.upper(i) !== "FIELDS") {
      const opt = c.upper(i);
      if (set && !mode && (opt === "FNX" || opt === "FXX")) {
        mode = opt;
        i++;
        continue;
      }
      if (keep || at !== undefined) throw Errors.syntax();
      if (opt === "KEEPTTL" && set) {
        keep = true;
        i++;
      } else if (opt === "PERSIST" && get) {
        at = null;
        i++;
      } else {
        at = expiry(c, i);
        i += 2;
      }
    }
  } else if (cmd === "HPERSIST") at = null;
  else if (!read && !del) {
    at = number(c, i++, 0) * unit + (cmd.endsWith("AT") ? 0 : t);
    if (!Number.isSafeInteger(at)) throw Errors.notInt();
    if (["NX", "XX", "LT", "GT"].includes(c.upper(i))) mode = c.upper(i++);
  }
  if (c.upper(i++) !== "FIELDS") throw Errors.syntax();
  const n = number(c, i++, 1),
    stride = set ? 2 : 1;
  if (c.argc - i !== n * stride) throw Errors.wrongArgs(cmd);
  const fs = Array.from({ length: n }, (_, j) => c.arg(i + j * stride));
  return s.withTransaction(() => {
    if (set) {
      if (mode && fs.some((f) => s.hExists(k, f, t) === (mode === "FNX"))) return R.int(0);
      const old = keep ? fs.map((f) => s.fieldTime(k, f, t)) : null;
      s.hSet(
        k,
        fs.map((f, j) => [f, c.arg(i + 1 + j * 2)]),
        t,
      );
      fs.forEach((f, j) => {
        const time = old?.[j] ?? at;
        if (time != null) deadline(c, k, f, time);
      });
      return R.int(1);
    }
    return R.array(
      fs.map((f) => {
        const value = s.hGet(k, f, t);
        if (get || del) {
          if (value !== null) {
            if (del) s.hDel(k, [f], t);
            else if (at !== undefined) deadline(c, k, f, at);
          }
          return R.bulk(value);
        }
        if (value === null) return R.int(-2);
        const prev = s.fieldTime(k, f, t);
        if (read) return R.int(prev === null ? -1 : Math.round((prev - (relative ? t : 0)) / unit));
        if (at === null && prev === null) return R.int(-1);
        if (
          (mode === "NX" && prev !== null) ||
          (mode === "XX" && prev === null) ||
          (mode === "GT" && at! <= (prev ?? Infinity)) ||
          (mode === "LT" && at! >= (prev ?? Infinity))
        )
          return R.int(0);
        deadline(c, k, f, at!);
        return R.int(at != null && at <= t ? 2 : 1);
      }),
    );
  });
}
