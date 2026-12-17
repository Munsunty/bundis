import type { CommandContext as C } from "../engine/context";
import { Errors, RespError } from "../engine/errors";
import { R, type Reply } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { createHash } from "node:crypto";
import { executeCore } from "../dispatcher";
import { number, keyword, fail } from "./shared";
import { matchPattern } from "../sidecar/pubsub";
import { Rdb, checksum } from "./dump";

// A fresh interpreter per invocation isolates globals and removes the need
// to trust a previous script. No JS bridge, package loader, OS, file or debug
// library is opened. Only textual chunks may be compiled.
const sha = (src: Uint8Array | string) => createHash("sha1").update(src).digest("hex");
const forbidden = new Set(
  "AUTH HELLO QUIT RESET CLIENT SELECT DEBUG CONFIG MAINT WATCH UNWATCH MULTI DISCARD EXEC SUBSCRIBE UNSUBSCRIBE PSUBSCRIBE PUNSUBSCRIBE SSUBSCRIBE SUNSUBSCRIBE SCRIPT EVAL EVALSHA FCALL FUNCTION".split(
    " ",
  ),
);
interface Library {
  name: string;
  source: string;
  names: string[];
}
const caches = new WeakMap<C["server"], Map<string, Uint8Array>>();
const libs = new WeakMap<C["server"], Library[]>();
type Invocation = { keys: Uint8Array[]; args: Uint8Array[]; fn?: string };

function run(c: C, src: Uint8Array, call: Invocation | null, names?: string[]): Reply {
  // Fengari exposes the Lua C API without TS declarations. Confine it to this adapter.
  const { lua: l, lauxlib: aux, lualib: lib, to_luastring: str } = require("fengari-web");
  const L = aux.luaL_newstate();
  let loading = !!names;
  let budget = 500;
  function abort(message: string): never {
    l.lua_pushstring(L, str(message));
    return l.lua_error(L) as never;
  }
  function check(status: number) {
    if (status !== l.LUA_OK) fail("Error running script: " + (l.lua_tojsstring(L, -1) ?? "Lua error"));
  }
  function push(v: Reply): void {
    switch (v.t) {
      case "error":
      case "simple":
        l.lua_newtable(L);
        l.lua_pushstring(L, str(v.t === "error" ? v.code + " " + v.msg : v.v));
        l.lua_setfield(L, -2, str(v.t === "error" ? "err" : "ok"));
        return;
      case "null":
        l.lua_pushboolean(L, false);
        return;
      case "bulk":
        if (v.v === null) l.lua_pushboolean(L, false);
        else l.lua_pushstring(L, typeof v.v === "string" ? str(v.v) : v.v);
        return;
      case "int":
      case "bignum": {
        const n = Number(v.v);
        if (n === (n | 0)) l.lua_pushinteger(L, n);
        else l.lua_pushnumber(L, n);
        return;
      }
      case "double":
      case "verbatim":
        l.lua_pushstring(L, str(String(v.v)));
        return;
      case "bool":
        l.lua_pushboolean(L, v.v);
        return;
      case "map":
        push(R.array(v.v.flatMap((p) => [...p])));
        return;
      default: {
        if (v.v === null) {
          l.lua_pushboolean(L, false);
          return;
        }
        l.lua_createtable(L, v.v.length, 0);
        v.v.forEach((el, i) => {
          push(el);
          l.lua_rawseti(L, -2, i + 1);
        });
        return;
      }
    }
  }
  let outputs = 0;
  function read(i: number, depth = 0): Reply {
    if (depth > 32 || ++outputs > 100000 || !l.lua_checkstack(L, 5))
      fail("script result too large or nested");
    switch (l.lua_type(L, i)) {
      case l.LUA_TSTRING:
        return R.bulk(l.lua_tolstring(L, i));
      case l.LUA_TNUMBER: {
        const v = Math.trunc(l.lua_tonumber(L, i));
        if (!Number.isFinite(v)) fail("invalid Lua number");
        return R.int(BigInt.asIntN(64, BigInt(v)));
      }
      case l.LUA_TBOOLEAN:
        return l.lua_toboolean(L, i) ? R.int(1) : R.nullReply();
      case l.LUA_TTABLE: {
        const absolute = l.lua_absindex(L, i);
        for (const k of ["ok", "err"]) {
          l.lua_pushstring(L, str(k));
          l.lua_rawget(L, absolute);
          const v = l.lua_type(L, -1) === l.LUA_TSTRING ? l.lua_tojsstring(L, -1) : undefined;
          l.lua_pop(L, 1);
          if (v !== undefined) {
            if (k === "ok") return R.simple(v.replace(/[\r\n]/g, " "));
            const [code, ...msg] = String(v).split(" ");
            return R.error(msg.length ? code! : "ERR", msg.length ? msg.join(" ") : v);
          }
        }
        const a: Reply[] = [];
        for (let j = 1; j <= l.lua_rawlen(L, absolute); j++) {
          l.lua_rawgeti(L, absolute, j);
          if (l.lua_isnil(L, -1)) {
            l.lua_pop(L, 1);
            break;
          }
          a.push(read(-1, depth + 1));
          l.lua_pop(L, 1);
        }
        return R.array(a);
      }
      default:
        return R.nullReply();
    }
  }
  // Redis scripts often modify JSON records. Keep cjson.null distinct from
  // Lua nil (which would delete an object property or truncate an array).
  const jsonNull = {};
  let nodes = 0;
  function limit(depth: number) {
    if (depth > 32 || ++nodes > 100000 || !l.lua_checkstack(L, 6)) abort("JSON too large or nested");
  }
  function pushJSON(value: unknown, depth = 0): void {
    limit(depth);
    if (value === null) l.lua_pushlightuserdata(L, jsonNull);
    else if (typeof value === "boolean") l.lua_pushboolean(L, value);
    else if (typeof value === "number") {
      if (!Number.isFinite(value)) abort("invalid JSON number");
      if (value === (value | 0)) l.lua_pushinteger(L, value);
      else l.lua_pushnumber(L, value);
    } else if (typeof value === "string") l.lua_pushstring(L, str(value));
    else if (Array.isArray(value)) {
      l.lua_createtable(L, value.length, 0);
      value.forEach((v, i) => {
        pushJSON(v, depth + 1);
        l.lua_rawseti(L, -2, i + 1);
      });
    } else if (typeof value === "object") {
      l.lua_newtable(L);
      for (const [k, v] of Object.entries(value)) {
        l.lua_pushstring(L, str(k));
        pushJSON(v, depth + 1);
        l.lua_rawset(L, -3);
      }
    } else abort("invalid JSON value");
  }
  function readJSON(index: number, depth = 0): unknown {
    limit(depth);
    switch (l.lua_type(L, index)) {
      case l.LUA_TNIL:
        return null;
      case l.LUA_TLIGHTUSERDATA:
        if (l.lua_touserdata(L, index) === jsonNull) return null;
        break;
      case l.LUA_TBOOLEAN:
        return l.lua_toboolean(L, index);
      case l.LUA_TSTRING:
        return l.lua_tojsstring(L, index);
      case l.LUA_TNUMBER: {
        const n = l.lua_tonumber(L, index);
        if (!Number.isFinite(n)) abort("invalid JSON number");
        return n;
      }
      case l.LUA_TTABLE: {
        const i = l.lua_absindex(L, index);
        const object: Record<string, unknown> = Object.create(null);
        let array = true,
          size = 0,
          max = 0;
        l.lua_pushnil(L);
        while (l.lua_next(L, i)) {
          const type = l.lua_type(L, -2);
          if (type !== l.LUA_TSTRING && type !== l.LUA_TNUMBER) abort("invalid JSON property");
          const key = type === l.LUA_TNUMBER ? l.lua_tonumber(L, -2) : l.lua_tojsstring(L, -2);
          if (Number.isSafeInteger(key) && key > 0) max = Math.max(max, key);
          else array = false;
          size++;
          object[key] = readJSON(-1, depth + 1);
          l.lua_pop(L, 1);
        }
        if (!array || !size) return object;
        if (max > Math.max(10, size * 2)) abort("excessively sparse JSON array");
        return Array.from({ length: max }, (_, j) => object[j + 1] ?? null);
      }
    }
    return abort("unsupported JSON value");
  }
  function invoke(protectedCall: boolean) {
    if (loading) abort("redis.call is not available during library registration");
    const args: Uint8Array[] = [];
    for (let i = 1; i <= l.lua_gettop(L); i++) {
      if (!l.lua_isstring(L, i)) abort("Redis command arguments must be strings or integers");
      args.push(
        l.lua_type(L, i) === l.LUA_TNUMBER ? str(String(l.lua_tonumber(L, i))) : l.lua_tolstring(L, i),
      );
    }
    if (!args.length) abort("missing command");
    const name = id(args[0]!).toUpperCase();
    const reply = forbidden.has(name)
      ? R.error("ERR", "This Redis command is not allowed from script")
      : (executeCore(c.conn, { name, args }, c.server, c.nowMs) ?? R.nullReply());
    if (!protectedCall && reply.t === "error") abort(reply.code + " " + reply.msg);
    push(reply);
    return 1;
  }
  const callbacks = new Map<string, number>();
  const register = () => {
    if (!loading || !names) abort("register_function is only available during FUNCTION LOAD");
    if (l.lua_istable(L, 1)) {
      l.lua_getfield(L, 1, str("function_name"));
      l.lua_getfield(L, 1, str("callback"));
    }
    if (!l.lua_isstring(L, -2) || !l.lua_isfunction(L, -1))
      abort("expected a function name and callback");
    const name: string = l.lua_tojsstring(L, -2);
    if (!/^[a-zA-Z0-9_]+$/.test(name) || callbacks.has(name))
      abort("invalid or duplicate function name");
    names.push(name);
    callbacks.set(name, aux.luaL_ref(L, l.LUA_REGISTRYINDEX));
    return 0;
  };
  function compile(code: Uint8Array) {
    if (code.length > 1024 * 1024) fail("script too large");
    check(aux.luaL_loadbufferx(L, code, code.length, str("@user_script"), str("t")));
  }
  try {
    compile(src);
    if (!call && !names) return R.ok();
    for (const [name, op] of [
      ["_G", "base"],
      ["math", "math"],
      ["table", "table"],
      ["string", "string"],
    ]) {
      aux.luaL_requiref(L, str(name), lib["luaopen_" + op], true);
      l.lua_pop(L, 1);
    }
    for (const key of [
      "dofile",
      "loadfile",
      "load",
      "print",
      "collectgarbage",
      "setmetatable",
      "getmetatable",
      "xpcall",
      "pcall",
    ]) {
      l.lua_pushnil(L);
      l.lua_setglobal(L, str(key));
    }
    l.lua_getglobal(L, str("table"));
    l.lua_getfield(L, -1, str("unpack"));
    l.lua_setglobal(L, str("unpack"));
    l.lua_pop(L, 1);
    l.lua_getglobal(L, str("string"));
    for (const f of ["dump", "rep"]) {
      l.lua_pushnil(L);
      l.lua_setfield(L, -2, str(f));
    }
    l.lua_pop(L, 1);
    l.lua_newtable(L);
    l.lua_pushlightuserdata(L, jsonNull);
    l.lua_setfield(L, -2, str("null"));
    l.lua_pushcfunction(L, () => {
      aux.luaL_checkstring(L, 1);
      let obj: unknown;
      try {
        obj = JSON.parse(l.lua_tojsstring(L, 1));
      } catch {
        abort("invalid JSON");
      }
      pushJSON(obj);
      return 1;
    });
    l.lua_setfield(L, -2, str("decode"));
    l.lua_pushcfunction(L, () => {
      const json = JSON.stringify(readJSON(1));
      l.lua_pushstring(L, str(json));
      return 1;
    });
    l.lua_setfield(L, -2, str("encode"));
    l.lua_setglobal(L, str("cjson"));
    l.lua_newtable(L);
    const methods = {
      call: () => invoke(false),
      pcall: () => invoke(true),
      register_function: register,
      sha1hex: () => {
        l.lua_pushstring(L, str(sha(aux.luaL_checkstring(L, 1))));
        return 1;
      },
      status_reply: () => {
        push(R.simple(l.lua_tojsstring(L, 1)));
        return 1;
      },
      error_reply: () => {
        push(R.error("ERR", l.lua_tojsstring(L, 1)));
        return 1;
      },
      log: () => 0,
      replicate_commands: () => 0,
    };
    for (const [name, cb] of Object.entries(methods)) {
      l.lua_pushcfunction(L, cb);
      l.lua_setfield(L, -2, str(name));
    }
    l.lua_setglobal(L, str("redis"));
    l.lua_sethook(
      L,
      () => {
        if (--budget <= 0) abort("script execution limit exceeded");
      },
      l.LUA_MASKCOUNT,
      1000,
    );
    const array = (a: Uint8Array[]) => push(R.array(a.map((v) => R.bulk(v))));
    if (names) {
      check(l.lua_pcall(L, 0, 0, 0));
      loading = false;
      if (!names.length) fail("No functions registered");
      if (!call) return R.ok();
      l.lua_rawgeti(L, l.LUA_REGISTRYINDEX, callbacks.get(call.fn!));
      array(call.keys);
      array(call.args);
    } else if (call) {
      array(call.keys);
      l.lua_setglobal(L, str("KEYS"));
      array(call.args);
      l.lua_setglobal(L, str("ARGV"));
    }
    check(l.lua_pcall(L, names ? 2 : 0, 1, 0));
    return read(-1);
  } finally {
    l.lua_close(L);
  }
}
function library(c: C, source: string): Library {
  const name = /^#!lua\s+name=([a-zA-Z0-9_]+)\s*(?:\n|$)/.exec(source)?.[1];
  if (!name) fail("Missing library metadata");
  const names: string[] = [];
  run(c, body(source), null, names);
  return { source, name, names };
}
const body = (source: string) => Buffer.from(source.slice(source.indexOf("\n") + 1));
function registry(c: C) {
  let list = libs.get(c.server);
  if (!list) {
    list = c.storage.libraries().map((source) => library(c, source));
    libs.set(c.server, list);
  }
  return list;
}
function functions(c: C) {
  const sub = c.upper(0),
    all = registry(c);
  let next = all.slice(),
    msg = R.ok();
  if (sub === "LIST") {
    let pattern = "*",
      code = false;
    for (let i = 1; i < c.argc; i++) {
      if (keyword(c, i, "LIBRARYNAME", "WITHCODE") === "LIBRARYNAME") pattern = c.str(++i);
      else code = true;
    }
    return R.array(
      all
        .filter((a) => matchPattern(pattern, a.name))
        .map((a) => {
          const props: [Reply, Reply][] = [
            [R.bulk("library_name"), R.bulk(a.name)],
            [R.bulk("engine"), R.bulk("LUA")],
            [
              R.bulk("functions"),
              R.array(
                a.names.map((n) =>
                  R.map([
                    [R.bulk("name"), R.bulk(n)],
                    [R.bulk("description"), R.nullReply()],
                    [R.bulk("flags"), R.set([])],
                  ]),
                ),
              ),
            ],
          ];
          if (code) props.push([R.bulk("library_code"), R.bulk(a.source)]);
          return R.map(props);
        }),
    );
  }
  if (sub === "DUMP") {
    const w = new Rdb();
    for (const a of all) {
      w.byte(245);
      w.str(Buffer.from(a.source));
    }
    return R.bulk(w.finish());
  }
  if (sub === "STATS")
    return R.map([
      [R.bulk("running_script"), R.nullReply()],
      [
        R.bulk("engines"),
        R.map([
          [
            R.bulk("LUA"),
            R.map([
              [R.bulk("libraries_count"), R.int(all.length)],
              [R.bulk("functions_count"), R.int(all.reduce((n, a) => n + a.names.length, 0))],
            ]),
          ],
        ]),
      ],
    ]);
  const install = (a: Library, replace: boolean) => {
    if (replace) next = next.filter((old) => old.name !== a.name);
    if (next.some((old) => old.name === a.name)) fail("Library already exists");
    if (next.some((old) => old.names.some((n) => a.names.includes(n)))) fail("Function already exists");
    next.push(a);
  };
  switch (sub) {
    case "FLUSH":
      flushArgs(c);
      next = [];
      break;
    case "DELETE":
      c.requireExactArgc(2);
      next = next.filter((a) => a.name !== c.str(1));
      if (next.length === all.length) fail("Library not found");
      break;
    case "LOAD": {
      const replace = c.argc === 3 && keyword(c, 1, "REPLACE") === "REPLACE";
      if (!replace) c.requireExactArgc(2);
      const a = library(c, c.str(c.argc - 1));
      install(a, replace);
      msg = R.bulk(a.name);
      break;
    }
    case "RESTORE": {
      if (c.argc > 3) throw Errors.syntax();
      const mode = c.argc === 3 ? keyword(c, 2, "REPLACE", "APPEND", "FLUSH") : "APPEND";
      if (mode === "FLUSH") next = [];
      const b = Buffer.from(c.arg(1));
      if (b.length < 10 || checksum(b.subarray(0, -8)) !== b.readBigUInt64LE(b.length - 8))
        fail("Invalid DUMP payload");
      const end = b.length - 10;
      let i = 0;
      while (i < end) {
        if (b[i++] !== 245) fail("Invalid library data");
        let len = b[i++]!;
        if (len >= 64 && len < 128) len = (len - 64) * 256 + b[i++]!;
        else if (len === 128 && i + 4 <= end) {
          len = b.readUInt32BE(i);
          i += 4;
        } else if (len >= 128) fail("Unsupported library encoding");
        if (!Number.isSafeInteger(len) || i + len > end) fail("Invalid library length");
        install(library(c, b.subarray(i, i + len).toString()), mode === "REPLACE");
        i += len;
      }
      break;
    }
    case "KILL":
      return R.error("NOTBUSY", "No scripts in execution right now.");
    default:
      throw Errors.syntax();
  }
  c.storage.saveLibraries(next.map((a) => a.source));
  libs.set(c.server, next);
  return msg;
}
function flushArgs(c: C) {
  if (c.argc === 2) keyword(c, 1, "SYNC", "ASYNC");
  else c.requireExactArgc(1);
}
export function scripting(c: C) {
  if (c.server.config.scripting === false) return R.error("ERR", "Lua scripting is disabled");
  if (c.cmd === "FUNCTION") return functions(c);
  let cache = caches.get(c.server);
  if (!cache) caches.set(c.server, (cache = new Map()));
  function remember(src: Uint8Array) {
    const key = sha(src);
    if (cache!.size >= 1024) cache!.delete(cache!.keys().next().value!);
    cache!.set(key, src);
    return key;
  }
  if (c.cmd === "SCRIPT") {
    switch (c.upper(0)) {
      case "LOAD":
        c.requireExactArgc(2);
        run(c, c.arg(1), null);
        return R.bulk(remember(c.arg(1)));
      case "FLUSH":
        flushArgs(c);
        cache.clear();
        return R.ok();
      case "EXISTS":
        c.requireArgc(2);
        return R.array(c.args.slice(2).map((k) => R.int(+cache!.has(id(k).toLowerCase()))));
      case "KILL":
        return R.error("NOTBUSY", "No scripts in execution right now.");
      default:
        throw Errors.syntax();
    }
  }
  const n = number(c, 1, 0);
  if (n > c.argc - 2) fail("Number of keys can't be greater than number of args");
  const args: Invocation = { keys: c.args.slice(3, 3 + n), args: c.args.slice(3 + n) };
  let src = c.arg(0);
  if (c.cmd === "EVALSHA") {
    const found = cache.get(c.str(0).toLowerCase());
    if (!found) return R.error("NOSCRIPT", "No matching script. Please use EVAL.");
    src = found;
  } else if (c.cmd === "FCALL") {
    args.fn = c.str(0);
    const lib = registry(c).find((a) => a.names.includes(args.fn!));
    if (!lib) fail("Function not found");
    src = body(lib.source);
  }
  const prev = c.conn.executing;
  c.conn.executing = true;
  try {
    // Redis keeps writes completed before a script raises a runtime error.
    return c.storage.withTransaction(() => {
      try {
        const reply = run(c, src, args, args.fn ? [] : undefined);
        if (c.cmd === "EVAL") remember(src);
        return reply;
      } catch (err) {
        if (err instanceof RespError) return R.error(err.code, err.message);
        throw err;
      }
    });
  } finally {
    c.conn.executing = prev;
  }
}
