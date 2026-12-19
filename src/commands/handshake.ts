/**
 * Handshake / connection commands (§2.2).
 *
 * These must be answered before (or alongside) data commands or the stock client
 * stalls during connect: HELLO, AUTH, SELECT, PING, INFO, QUIT, CLIENT, ECHO.
 */

import { version } from "../../package.json";
import { R, type Reply } from "../resp/types";
import { Errors } from "../engine/errors";
import type { CommandContext } from "../engine/context";

/** HELLO [protover [AUTH user pass] [SETNAME name]] → RESP3 server-info map. */
export function hello(ctx: CommandContext): Reply {
  let i = 0;
  if (ctx.argOpt(i) !== undefined && /^\d+$/.test(ctx.str(i))) {
    const proto = parseInt(ctx.str(i), 10);
    if (proto !== 2 && proto !== 3) {
      return R.error("NOPROTO", "unsupported protocol version");
    }
    ctx.conn.proto = proto;
    i++;
  }
  // Optional AUTH / SETNAME sub-options.
  while (ctx.argOpt(i) !== undefined) {
    const opt = ctx.upper(i);
    if (opt === "AUTH") {
      const pass = ctx.str(i + 2); // user is ctx.str(i+1), ignored (single user)
      if (!authenticate(ctx, pass)) return R.error(...wrongPass());
      ctx.conn.authed = true;
      i += 3;
    } else if (opt === "SETNAME") {
      if (/[^!-~]/.test(ctx.str(i + 1))) throw Errors.syntax();
      ctx.conn.name = ctx.str(i + 1);
      i += 2;
    } else {
      throw Errors.syntax();
    }
  }
  if (requiresAuth(ctx) && !ctx.conn.authed) return R.error(...noAuth());
  ctx.conn.state = "READY";
  return helloMap(ctx);
}

/** AUTH [user] pass */
export function auth(ctx: CommandContext): Reply {
  ctx.requireArgc(1);
  if (ctx.argc > 2) throw Errors.wrongArgs(ctx.cmd);
  const pass = ctx.argc >= 2 ? ctx.str(1) : ctx.str(0);
  if (ctx.server.config.password === null) {
    // No password configured: Redis errors, but we stay lenient and accept.
    ctx.conn.authed = true;
    return R.ok();
  }
  if (!authenticate(ctx, pass)) throw Errors.wrongPass();
  ctx.conn.authed = true;
  return R.ok();
}

export function ping(ctx: CommandContext): Reply {
  if (ctx.argc > 1) throw Errors.wrongArgs("ping");
  if (ctx.argc >= 1) return R.bulk(ctx.arg(0));
  return R.simple("PONG");
}

export function select(ctx: CommandContext): Reply {
  ctx.requireExactArgc(1);
  const idx = Number(ctx.int(0));
  if (idx < 0 || idx >= ctx.server.databases.length) return R.error("ERR", "DB index is out of range");
  ctx.conn.db = idx;
  return R.ok();
}

export function echo(ctx: CommandContext): Reply {
  ctx.requireExactArgc(1);
  return R.bulk(ctx.arg(0));
}

export function quit(ctx: CommandContext): null {
  ctx.conn.send(R.ok());
  ctx.conn.end(); // delivers every pending reply, then closes
  return null; // reply already written; socket is closing
}

export function info(ctx: CommandContext): Reply {
  const lines = [
    "# Server",
    "redis_version:7.4.0",
    "redis_mode:standalone",
    "bundis_version:" + version,
    "run_id:bundis",
    "tcp_port:" + ctx.server.port,
    "",
    "# Clients",
    "connected_clients:" + ctx.server.clients.size,
    "blocked_clients:" + ctx.server.waiters.size,
    "",
    "# Memory",
    `used_memory:${process.memoryUsage().rss}`,
    `maxmemory:${ctx.server.config.maxMemoryBytes}`,
    "maxmemory_policy:noeviction", // data lives in SQLite; only caches evict
    "",
  ];
  const sections = new Set(Array.from({ length: ctx.argc }, (_, i) => ctx.upper(i)));
  const all =
    !sections.size || sections.has("ALL") || sections.has("DEFAULT") || sections.has("EVERYTHING");
  if (all || sections.has("KEYSPACE")) {
    lines.push("# Keyspace");
    ctx.server.storage
      .keyspace(ctx.nowMs, ctx.server.databases.length)
      .forEach(({ keys, expires, ttlSum }, i) => {
        if (keys)
          lines.push(
            "db" +
              i +
              ":keys=" +
              keys +
              ",expires=" +
              expires +
              ",avg_ttl=" +
              (expires ? Math.round(ttlSum / expires) : 0),
          );
      });
    lines.push("");
  }
  const stats = (ctx.server.storage as { stats?: () => Record<string, number> }).stats?.();
  if (stats) {
    lines.push(
      "# Cache",
      `cache_entries:${stats.entries}`,
      `cache_bytes:${stats.bytes}`,
      `cache_max_bytes:${stats.maxBytes}`,
      `cache_hits:${stats.hits}`,
      `cache_misses:${stats.misses}`,
      `cache_evicted_idle:${stats.evictedIdle}`,
      `cache_evicted_lru:${stats.evictedLru}`,
      "",
    );
  }
  const maint = ctx.server.maintenance;
  if (maint) {
    lines.push("# Maintenance");
    for (const [k, v] of Object.entries(maint.status(ctx.nowMs))) lines.push(`${k}:${v}`);
    lines.push("");
  }
  let selected = false;
  return R.verbatim(
    "txt",
    lines
      .filter((line) => {
        if (line.startsWith("# ")) selected = sections.has(line.slice(2).toUpperCase());
        return all || selected;
      })
      .join("\r\n"),
  );
}

/** CLIENT SETINFO/SETNAME/GETNAME/ID/... — lenient, returns sensible replies. */
export function client(ctx: CommandContext): Reply {
  const sub = ctx.upper(0);
  const row = (conn: typeof ctx.conn) =>
    "id=" +
    conn.id +
    " name=" +
    conn.name +
    " db=" +
    conn.db +
    " sub=" +
    conn.channels.size +
    " psub=" +
    conn.patterns.size +
    " ssub=" +
    conn.shards.size +
    " resp=" +
    conn.proto;
  switch (sub) {
    case "LIST": {
      let clients = [...ctx.server.clients];
      if (ctx.argc > 1) {
        if (ctx.upper(1) === "ID") {
          ctx.requireArgc(3);
          const ids = new Set(Array.from({ length: ctx.argc - 2 }, (_, i) => Number(ctx.int(i + 2))));
          clients = clients.filter((c) => ids.has(c.id));
        } else if (ctx.upper(1) === "TYPE") {
          ctx.requireExactArgc(3);
          const type = ctx.upper(2);
          if (type === "NORMAL" || type === "PUBSUB")
            clients = clients.filter((c) => c.inSubscribeMode() === (type === "PUBSUB"));
          else if (["MASTER", "SLAVE", "REPLICA"].includes(type)) clients = [];
          else throw Errors.syntax();
        } else throw Errors.syntax();
      }
      return R.verbatim("txt", clients.map((c) => row(c) + "\n").join(""));
    }
    case "UNBLOCK": {
      if (ctx.argc !== 2 && ctx.argc !== 3) throw Errors.syntax();
      const id = Number(ctx.int(1));
      const mode = ctx.argc === 3 ? ctx.upper(2) : "TIMEOUT";
      if (mode !== "TIMEOUT" && mode !== "ERROR") throw Errors.syntax();
      const conn = [...ctx.server.clients].find((c) => c.id === id);
      return R.int(conn && ctx.server.waiters.unblock(conn, mode === "ERROR") ? 1 : 0);
    }
    case "SETNAME":
      ctx.requireExactArgc(2);
      if (/[^!-~]/.test(ctx.str(1))) throw Errors.syntax();
      ctx.conn.name = ctx.str(1);
      return R.ok();
    case "GETNAME":
      ctx.requireExactArgc(1);
      return R.bulk(ctx.conn.name || null);
    case "ID":
      ctx.requireExactArgc(1);
      return R.int(ctx.conn.id);
    case "SETINFO":
      return R.ok();
    case "INFO":
      ctx.requireExactArgc(1);
      return R.verbatim("txt", row(ctx.conn) + "\n");
    default:
      return R.error("ERR", "Unknown subcommand or wrong number of arguments for CLIENT");
  }
}

// ── helpers ──────────────────────────────────────────────────────────────---

function helloMap(ctx: CommandContext): Reply {
  return R.map([
    [R.bulk("server"), R.bulk("bundis")],
    [R.bulk("version"), R.bulk(version)],
    [R.bulk("proto"), R.int(ctx.conn.proto)],
    [R.bulk("id"), R.int(ctx.conn.id)],
    [R.bulk("mode"), R.bulk("standalone")],
    [R.bulk("role"), R.bulk("master")],
    [R.bulk("modules"), R.array([])],
  ]);
}

function authenticate(ctx: CommandContext, pass: string): boolean {
  const expected = ctx.server.config.password;
  return expected === null || expected === pass;
}

function requiresAuth(ctx: CommandContext): boolean {
  return ctx.server.config.password !== null;
}

// Small adapters so we can `R.error(...wrongPass())` cleanly.
function wrongPass(): [string, string] {
  const e = Errors.wrongPass();
  return [e.code, e.message];
}
function noAuth(): [string, string] {
  const e = Errors.noAuth();
  return [e.code, e.message];
}
