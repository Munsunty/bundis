/**
 * L4 Dispatcher — command routing table + execution policy.
 *
 * Compatibility extends by adding cases here (§3.3). `dispatch` applies the
 * connection-level policy (auth gate, SUBSCRIBED-mode restriction, MULTI
 * queueing) then delegates to `executeCore`, which looks up the handler, builds
 * the context, and turns thrown errors into RESP error replies. EXEC reuses
 * `executeCore` directly to run queued commands.
 */

import { hashKey } from "./sidecar/watch";
import { validArity, positions } from "./engine/arity";
import { R, type Reply } from "./resp/types";
import type { Command } from "./resp/types";
import { CommandContext, type ServerContext } from "./engine/context";
import { Errors, toRespError } from "./engine/errors";
import type { Connection } from "./connection";

import * as keys from "./commands/keys";
import * as fields from "./commands/fields";
import * as collections from "./commands/collections";
import * as ranges from "./commands/ranges";
import * as binary from "./commands/binary";
import * as sort from "./commands/sort";
import * as geo from "./commands/geo";
import * as hll from "./commands/hll";
import * as stream from "./commands/stream";
import * as dump from "./commands/dump";
import * as instance from "./commands/instance";
import * as lua from "./commands/lua";
import * as increx from "./commands/increx";
import * as handshake from "./commands/handshake";
import * as string from "./commands/string";
import * as expire from "./commands/expire";
import * as multikey from "./commands/multikey";
import * as hash from "./commands/hash";
import * as set from "./commands/set";
import * as list from "./commands/list";
import * as zset from "./commands/zset";
import * as pubsub from "./commands/pubsub";
import * as txn from "./commands/transaction";
import * as admin from "./commands/admin";

/** A command handler. Returns the reply, or null if it wrote its own output. */
export type Handler = (ctx: CommandContext) => Reply | null;

const TABLE: Record<string, Handler> = {
  // handshake / connection
  HELLO: handshake.hello,
  AUTH: handshake.auth,
  PING: handshake.ping,
  SELECT: handshake.select,
  ECHO: handshake.echo,
  QUIT: handshake.quit,
  INFO: handshake.info,
  CLIENT: handshake.client,

  GETEX: keys.getex,
  EXPIRETIME: keys.expiretime,
  PEXPIRETIME: keys.expiretime,
  KEYS: keys.keys,
  RANDOMKEY: keys.keys,
  SCAN: keys.scan,
  HSCAN: keys.scan,
  SSCAN: keys.scan,
  ZSCAN: keys.scan,
  COPY: keys.copy,
  RENAME: keys.copy,
  RENAMENX: keys.copy,
  TOUCH: string.exists,
  HSTRLEN: (c) => R.int(c.storage.hGet(c.arg(0), c.arg(1), c.nowMs)?.length ?? 0),
  HRANDFIELD: fields.randomField,
  HGETDEL: fields.fields,
  HGETEX: fields.fields,
  HSETEX: fields.fields,
  HEXPIRE: fields.fields,
  HPEXPIRE: fields.fields,
  HEXPIREAT: fields.fields,
  HPEXPIREAT: fields.fields,
  HTTL: fields.fields,
  HPTTL: fields.fields,
  HEXPIRETIME: fields.fields,
  HPEXPIRETIME: fields.fields,
  HPERSIST: fields.fields,
  SMOVE: collections.smove,
  SMISMEMBER: collections.smismember,
  SUNION: collections.algebra,
  SUNIONSTORE: collections.algebra,
  SINTER: collections.algebra,
  SINTERSTORE: collections.algebra,
  SINTERCARD: collections.algebra,
  SDIFF: collections.algebra,
  SDIFFSTORE: collections.algebra,
  ZUNION: collections.algebra,
  ZUNIONSTORE: collections.algebra,
  ZINTER: collections.algebra,
  ZINTERSTORE: collections.algebra,
  ZINTERCARD: collections.algebra,
  ZDIFF: collections.algebra,
  ZDIFFSTORE: collections.algebra,
  LSET: collections.listEdit,
  LINSERT: collections.listEdit,
  LTRIM: collections.listEdit,
  LREM: collections.listEdit,
  LPOS: collections.listEdit,
  LPUSHX: collections.listEdit,
  RPUSHX: collections.listEdit,
  LMOVE: collections.move,
  BLMOVE: collections.move,
  RPOPLPUSH: collections.move,
  BRPOPLPUSH: collections.move,
  BLPOP: collections.pop,
  BRPOP: collections.pop,
  LMPOP: collections.pop,
  BLMPOP: collections.pop,
  ZPOPMIN: collections.pop,
  ZPOPMAX: collections.pop,
  BZPOPMIN: collections.pop,
  BZPOPMAX: collections.pop,
  ZMPOP: collections.pop,
  BZMPOP: collections.pop,
  ZINCRBY: ranges.zextra,
  ZMSCORE: ranges.zextra,
  ZRANK: ranges.zextra,
  ZREVRANK: ranges.zextra,
  ZRANDMEMBER: ranges.zextra,
  ZRANGE: ranges.sortedRange,
  ZRANGESTORE: ranges.sortedRange,
  ZCOUNT: ranges.sortedRange,
  ZLEXCOUNT: ranges.sortedRange,
  ZRANGEBYLEX: ranges.sortedRange,
  ZREVRANGEBYLEX: ranges.sortedRange,
  ZREVRANGEBYSCORE: ranges.sortedRange,
  ZREMRANGEBYLEX: ranges.sortedRange,
  ZREMRANGEBYRANK: ranges.sortedRange,
  ZREMRANGEBYSCORE: ranges.sortedRange,
  GETRANGE: binary.binary,
  SUBSTR: binary.binary,
  SETRANGE: binary.binary,
  GETBIT: binary.binary,
  SETBIT: binary.binary,
  BITPOS: binary.binary,
  BITCOUNT: binary.binary,
  BITFIELD: binary.binary,
  LCS: binary.lcs,
  BITOP: binary.bitop,
  SORT: sort.sort,
  GEOADD: geo.geo,
  GEOHASH: geo.geo,
  GEOPOS: geo.geo,
  GEODIST: geo.geo,
  GEOSEARCH: geo.geo,
  GEOSEARCHSTORE: geo.geo,
  PFADD: hll.hll,
  PFCOUNT: hll.hll,
  PFMERGE: hll.hll,
  XADD: stream.stream,
  XLEN: stream.stream,
  XRANGE: stream.stream,
  XREVRANGE: stream.stream,
  XSETID: stream.stream,
  XTRIM: stream.stream,
  XDEL: stream.stream,
  XPENDING: stream.pending,
  XACK: stream.pending,
  XCLAIM: stream.pending,
  XAUTOCLAIM: stream.pending,
  XREAD: stream.xread,
  XREADGROUP: stream.xread,
  XGROUP: stream.xgroup,
  XINFO: stream.info,
  DUMP: dump.dump,
  RESTORE: dump.restore,
  TIME: instance.instance,
  LASTSAVE: instance.instance,
  WAIT: instance.instance,
  DEBUG: instance.instance,
  OBJECT: instance.instance,
  SCRIPT: lua.scripting,
  FUNCTION: lua.scripting,
  FCALL: lua.scripting,
  EVAL: lua.scripting,
  EVALSHA: lua.scripting,
  INCREX: increx.increx,
  // string / kv
  SET: string.set,
  GET: string.get,
  GETSET: string.getset,
  GETDEL: string.getdel,
  APPEND: string.append,
  STRLEN: string.strlen,
  DEL: string.del,
  UNLINK: string.del,
  EXISTS: string.exists,
  INCR: string.incr,
  DECR: string.decr,
  INCRBY: string.incrby,
  DECRBY: string.decrby,
  INCRBYFLOAT: string.incrbyfloat,

  // multi-key
  MGET: multikey.mget,
  MSET: multikey.mset,
  MSETNX: multikey.msetnx,
  SETEX: multikey.setex,
  PSETEX: multikey.psetex,
  SETNX: multikey.setnx,

  // expiry
  EXPIRE: expire.expire,
  PEXPIRE: expire.pexpire,
  EXPIREAT: expire.expireat,
  PEXPIREAT: expire.pexpireat,
  TTL: expire.ttl,
  PTTL: expire.pttl,
  PERSIST: expire.persist,

  // hash
  HSET: hash.hset,
  HMSET: hash.hmset,
  HSETNX: hash.hsetnx,
  HGET: hash.hget,
  HMGET: hash.hmget,
  HGETALL: hash.hgetall,
  HDEL: hash.hdel,
  HEXISTS: hash.hexists,
  HKEYS: hash.hkeys,
  HVALS: hash.hvals,
  HLEN: hash.hlen,
  HINCRBY: hash.hincrby,
  HINCRBYFLOAT: hash.hincrbyfloat,

  // set
  SADD: set.sadd,
  SREM: set.srem,
  SISMEMBER: set.sismember,
  SMEMBERS: set.smembers,
  SCARD: set.scard,
  SRANDMEMBER: set.srandmember,
  SPOP: set.spop,

  // list
  LPUSH: list.lpush,
  RPUSH: list.rpush,
  LPOP: list.lpop,
  RPOP: list.rpop,
  LRANGE: list.lrange,
  LLEN: list.llen,
  LINDEX: list.lindex,

  // zset
  ZADD: zset.zadd,
  ZREVRANGE: zset.zrevrange,
  ZRANGEBYSCORE: zset.zrangebyscore,
  ZSCORE: zset.zscore,
  ZCARD: zset.zcard,
  ZREM: zset.zrem,

  // pub/sub
  SSUBSCRIBE: pubsub.shard,
  SUNSUBSCRIBE: pubsub.shard,
  SPUBLISH: (c) => R.int(c.server.hub.spublish(c.str(0), c.arg(1))),
  SUBSCRIBE: pubsub.subscribe,
  UNSUBSCRIBE: pubsub.unsubscribe,
  PSUBSCRIBE: pubsub.psubscribe,
  PUNSUBSCRIBE: pubsub.punsubscribe,
  PUBLISH: pubsub.publish,
  PUBSUB: pubsub.pubsub,

  // transactions
  MULTI: txn.multi,
  EXEC: txn.exec,
  DISCARD: txn.discard,
  WATCH: txn.watch,
  UNWATCH: txn.unwatch,
  RESET: txn.reset,

  // server / admin
  TYPE: admin.type,
  DBSIZE: admin.dbsize,
  FLUSHDB: admin.flushall,
  FLUSHALL: admin.flushall,
  CONFIG: admin.config,
  COMMAND: admin.command,
  MAINT: admin.maint,
};

/** Number of dispatchable commands (COMMAND COUNT). */
export function commandNames(): string[] {
  return Object.keys(TABLE);
}
export function commandCount(): number {
  return Object.keys(TABLE).length;
}

/** Commands permitted while in SUBSCRIBED mode (§6.1). */
const SUBSCRIBE_ALLOWED = new Set([
  "SSUBSCRIBE",
  "SUNSUBSCRIBE",
  "SUBSCRIBE",
  "UNSUBSCRIBE",
  "PSUBSCRIBE",
  "PUNSUBSCRIBE",
  "PUBSUB",
  "PING",
  "QUIT",
  "RESET",
]);

/** Commands allowed before auth when a password is configured. */
const PREAUTH_ALLOWED = new Set(["HELLO", "AUTH", "QUIT", "RESET"]);

/** Commands that are not queued during MULTI (they drive the transaction). */
const TXN_CONTROL = new Set(["EXEC", "DISCARD", "MULTI", "WATCH", "RESET"]);

/**
 * Top-level entry for one inbound command. Applies connection policy and writes
 * the reply (handlers that manage their own output return null).
 */
export function dispatch(
  conn: Connection,
  command: Command,
  server: ServerContext,
  nowMs: number,
): void {
  if (command.name === "") return; // empty multibulk / blank inline line
  // A closing connection (QUIT, fatal error) runs nothing further: the rest of
  // its pipeline could not be answered.
  if (conn.closed) return;

  if (server.waiters.defer(conn, command)) return;
  // Auth gate.
  if (server.config.password !== null && !conn.authed && !PREAUTH_ALLOWED.has(command.name)) {
    conn.send(errReply(Errors.noAuth()));
    return;
  }

  // SUBSCRIBED-mode restriction.
  if (conn.inSubscribeMode() && !SUBSCRIBE_ALLOWED.has(command.name)) {
    conn.send(errReply(Errors.unsupportedInSubscribe(command.name)));
    return;
  }

  if (TABLE[command.name] && !validArity(command.name, command.args.length)) {
    if (conn.txn) conn.txn.error = true;
    conn.send(errReply(Errors.wrongArgs(command.name)));
    return;
  }

  // MULTI queueing.
  if (conn.txn && !TXN_CONTROL.has(command.name)) {
    if (!TABLE[command.name]) {
      conn.txn.error = true;
      conn.send(errReply(Errors.unknownCmd(command.name, argStrings(command))));
      return;
    }
    if (
      ["SUBSCRIBE", "UNSUBSCRIBE", "PSUBSCRIBE", "PUNSUBSCRIBE", "SSUBSCRIBE", "SUNSUBSCRIBE"].includes(
        command.name,
      )
    ) {
      // (P)SUBSCRIBE/(P)UNSUBSCRIBE inside MULTI would flip the connection
      // mode mid-EXEC and desync the client's reply matching (Redis rejects).
      conn.txn.error = true;
      conn.send(
        errReply({
          code: "ERR",
          message: `${command.name} is not allowed in transactions`,
        }),
      );
      return;
    }
    conn.txn.queued.push(command);
    conn.send(R.simple("QUEUED"));
    return;
  }

  const reply = executeCore(conn, command, server, nowMs);
  if (reply !== null) conn.send(reply);
}

/**
 * Look up and run a single command, returning its reply (or null if the handler
 * wrote its own output). Never throws: thrown errors become RESP error replies.
 */
export function executeCore(
  conn: Connection,
  command: Command,
  server: ServerContext,
  nowMs: number,
): Reply | null {
  const handler = Object.hasOwn(TABLE, command.name) ? TABLE[command.name] : undefined;
  if (!handler) {
    return errReply(Errors.unknownCmd(command.name, argStrings(command)));
  }
  if (!validArity(command.name, command.args.length)) return errReply(Errors.wrongArgs(command.name));
  const ctx = new CommandContext(conn, server, command.args, nowMs);
  try {
    const result = handler(ctx);
    // Keep bounded, best-effort IDLETIME data. Do not retain credentials or values.
    if (server.trackIdle && result?.t !== "error") {
      const [first, last, step] = positions(command.name);
      const access = server.access;
      for (let i = first; i > 0 && i <= (last < 0 ? command.args.length + last : last); i += step) {
        const key = command.args[i];
        if (!key || key.length > 1024) continue;
        if (access.size >= 16384) access.delete(access.keys().next().value!);
        access.set(hashKey(ctx.physical(key)), nowMs);
      }
    }
    return result;
  } catch (err) {
    return errReply(toRespError(err));
  }
}

function errReply(e: { code: string; message: string }): Reply {
  return R.error(e.code, e.message);
}

const DEC = new TextDecoder();

function argStrings(command: Command): string[] {
  return command.args.slice(1).map((a) => DEC.decode(a));
}
