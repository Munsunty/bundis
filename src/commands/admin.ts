/**
 * Server/admin commands: TYPE, DBSIZE, FLUSHDB, FLUSHALL, CONFIG, COMMAND, MAINT.
 *
 * These exist because real tooling sends them before doing anything useful:
 * integration tests flush between cases, redis-cli probes TYPE/COMMAND on
 * connect, and client libraries (BullMQ, connect-redis, health checks) read
 * CONFIG GET at init. CONFIG SET is lenient for Redis parameters — it never
 * honors security-sensitive ones (dir, save, …); values are accepted and
 * dropped so init-time probes succeed. The bundis-specific `maint-*`
 * parameters (worker maintenance mode) are validated and applied at runtime.
 */

import { matchPattern as globMatch } from "../sidecar/pubsub";
import { R, type Reply } from "../resp/types";
import { Errors, RespError } from "../engine/errors";
import { arities, positions, writes } from "../engine/arity";
import { commandCount, commandNames } from "../dispatcher";
import type { CommandContext } from "../engine/context";
import { MAINT_PARAM_SPECS, parseMaintParams } from "../sidecar/maintenance";

export function type(ctx: CommandContext): Reply {
  ctx.requireExactArgc(1);
  return R.simple(ctx.storage.typeOf(ctx.arg(0), ctx.nowMs) ?? "none");
}

export function dbsize(ctx: CommandContext): Reply {
  ctx.requireExactArgc(0);
  return R.int(ctx.storage.dbsize(ctx.nowMs));
}

/** FLUSHDB/FLUSHALL [ASYNC|SYNC] — clear one logical database or the whole keyspace. */
export function flushall(ctx: CommandContext): Reply {
  if (ctx.argc > 1) return R.error("ERR", "syntax error");
  if (ctx.argc === 1) {
    const mode = ctx.upper(0);
    if (mode !== "ASYNC" && mode !== "SYNC") return R.error("ERR", "syntax error");
  }
  if (ctx.cmd === "FLUSHDB") ctx.storage.flushAll();
  else ctx.server.storage.flushAll();
  return R.ok();
}

/** Values reported by CONFIG GET (kept truthful to the actual configuration). */
function configValues(ctx: CommandContext): Record<string, string> {
  return {
    maxmemory: String(ctx.server.config.maxMemoryBytes),
    "maxmemory-policy": "noeviction",
    appendonly: "no",
    save: "",
    databases: String(ctx.server.databases.length),
    "proto-max-bulk-len": String(512 * 1024 * 1024),
    ...ctx.server.maintenance?.configValues(),
  };
}

export function config(ctx: CommandContext): Reply {
  ctx.requireArgc(1);
  const sub = ctx.upper(0);
  switch (sub) {
    case "GET": {
      ctx.requireArgc(2);
      const values = configValues(ctx);
      // Dedupe across overlapping patterns: each parameter appears at most once.
      const matched = new Map<string, string>();
      for (let i = 1; i < ctx.argc; i++) {
        const pattern = ctx.str(i).toLowerCase();
        for (const [name, value] of Object.entries(values)) {
          if (globMatch(pattern, name)) matched.set(name, value);
        }
      }
      return R.map([...matched].map(([name, value]) => [R.bulk(name), R.bulk(value)]));
    }
    case "SET": {
      // Validate arity like Redis (at least one name/value pair → an even
      // number of trailing tokens).
      if (ctx.argc < 3 || ctx.argc % 2 === 0) throw Errors.wrongArgs("config|set");
      const maintPairs: Array<[string, string]> = [];
      for (let i = 1; i < ctx.argc; i += 2) {
        const name = ctx.str(i).toLowerCase();
        if (name in MAINT_PARAM_SPECS) maintPairs.push([name, ctx.str(i + 1)]);
        // Other parameters: lenient stub — accepted, never applied.
      }
      if (maintPairs.length > 0) {
        const maint = ctx.server.maintenance;
        if (!maint) {
          return R.error("ERR", "maintenance is off (start the server with --maintenance worker)");
        }
        // All-or-nothing: validate every pair before applying any.
        const parsed = parseMaintParams(maintPairs);
        if ("error" in parsed) return R.error("ERR", parsed.error);
        maint.apply(parsed.ok);
      }
      return R.ok();
    }
    case "RESETSTAT":
    case "REWRITE":
      return R.ok();
    default:
      return R.error(
        "ERR",
        `Unknown CONFIG subcommand or wrong number of arguments for '${ctx.str(0)}'`,
      );
  }
}

export function command(ctx: CommandContext): Reply {
  const names = commandNames();
  const info = (name: string): Reply => {
    const arity = arities[name];
    if (arity === undefined) return R.nullReply();
    const [first, last, step] = positions(name);
    const flags = writes.has(name) ? ["write"] : first ? ["readonly"] : [];
    return R.array([
      R.bulk(name.toLowerCase()),
      R.int(arity),
      R.set(flags.map((v) => R.bulk(v))),
      R.int(first),
      R.int(last),
      R.int(step),
      R.set([]),
      R.set([]),
      R.array([]),
      R.array([]),
    ]);
  };
  if (ctx.argc === 0) return R.array(names.map(info));
  const requested =
    ctx.argc === 1 ? names : Array.from({ length: ctx.argc - 1 }, (_, i) => ctx.upper(i + 1));
  switch (ctx.upper(0)) {
    case "COUNT":
      return R.int(commandCount());
    case "LIST": {
      if (
        ctx.argc !== 1 &&
        (ctx.argc !== 4 || ctx.upper(1) !== "FILTERBY" || ctx.upper(2) !== "PATTERN")
      )
        throw Errors.syntax();
      return R.set(
        names
          .map((v) => v.toLowerCase())
          .filter((n) => ctx.argc === 1 || globMatch(ctx.str(3).toLowerCase(), n))
          .map((v) => R.bulk(v)),
      );
    }
    case "DOCS":
      return R.map(requested.filter((n) => arities[n]).map((n) => [R.bulk(n.toLowerCase()), R.map([])]));
    case "INFO":
      return R.array(requested.map(info));
    case "GETKEYS":
    case "GETKEYSANDFLAGS": {
      const name = ctx.upper(1);
      if (!arities[name]) throw new RespError("ERR", "Invalid command specified");
      let [first, last, step] = positions(name);
      const args = ctx.args.slice(2);
      const counts: Record<string, number> = {
        EVAL: 2,
        EVALSHA: 2,
        FCALL: 2,
        BLMPOP: 2,
        BZMPOP: 2,
        LMPOP: 1,
        ZMPOP: 1,
        ZDIFF: 1,
        ZINTER: 1,
        ZUNION: 1,
        ZINTERCARD: 1,
        SINTERCARD: 1,
      };
      const countIndex = counts[name];
      if (countIndex) {
        const n = Number(ctx.int(countIndex + 1));
        first = countIndex + 1;
        last = first + n - 1;
        step = 1;
      } else if (name === "XREAD" || name === "XREADGROUP") {
        first = args.findIndex((_, j) => ctx.upper(j + 1) === "STREAMS") + 1;
        last = first + (args.length - first) / 2 - 1;
        step = 1;
      } else if (name === "XINFO" || name === "XGROUP" || name === "OBJECT") {
        first = last = 2;
        step = 1;
      }
      if (!first) throw new RespError("ERR", "The command has no key arguments");
      if (last < 0) last += args.length;
      if (last >= args.length || !Number.isInteger(last)) throw Errors.syntax();
      const keys: Reply[] = [];
      for (let i = first; i <= last; i += step) {
        const key = R.bulk(args[i]!);
        keys.push(
          ctx.upper(0) === "GETKEYS"
            ? key
            : R.array([key, R.set([R.bulk(writes.has(name) ? "RW" : "RO")])]),
        );
      }
      return R.array(keys);
    }
    default:
      throw new RespError("ERR", "Unknown subcommand or wrong number of arguments");
  }
}

/**
 * MAINT RUN | STATUS — bundis extension for worker maintenance mode.
 * RUN starts a cycle now; STATUS returns the same fields as INFO maintenance.
 */
export function maint(ctx: CommandContext): Reply {
  ctx.requireExactArgc(1);
  const m = ctx.server.maintenance;
  if (!m) return R.error("ERR", "maintenance is off (start the server with --maintenance worker)");
  switch (ctx.upper(0)) {
    case "RUN": {
      const err = m.runNow();
      return err === null ? R.ok() : R.error("ERR", err);
    }
    case "STATUS":
      return R.map(
        Object.entries(m.status(ctx.nowMs)).map(([k, v]) => [
          R.bulk(k),
          typeof v === "number" && Number.isInteger(v) ? R.int(v) : R.bulk(String(v)),
        ]),
      );
    default:
      return R.error("ERR", `Unknown MAINT subcommand '${ctx.str(0)}' (expected RUN or STATUS)`);
  }
}
