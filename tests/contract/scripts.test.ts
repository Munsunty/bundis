import { test, expect } from "bun:test";
import { withServer, type Harness } from "../helpers/server-harness";

function check(
  title: string,
  run: (cmd: (...args: (string | number)[]) => Promise<any>, h: Harness) => Promise<void>,
) {
  test(title, () =>
    withServer((h) => run((name, ...args) => h.client.send(String(name), args.map(String)), h)),
  );
}

check("EVAL / EVALSHA with KEYS, ARGV, lock release and script cache", async (r, { client: c }) => {
  expect(await c.eval("return ARGV[1]", 0, "value")).toBe("value");
  const code =
    "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";
  const sha = await c.script("LOAD", code);
  expect(sha).toHaveLength(40);
  await c.set("lock", "mine");
  expect(await c.evalsha(sha, 1, "lock", "other")).toBe(0);
  expect(await c.evalsha(sha, 1, "lock", "mine")).toBe(1);
  expect(await c.script("EXISTS", sha)).toEqual([1]);
  await c.script("FLUSH");
  await expect(c.evalsha(sha, 1, "lock", "mine")).rejects.toThrow(/NOSCRIPT/);
  expect(
    await c.eval(
      "return {redis.call('incr', KEYS[1]), redis.call('expire', KEYS[1], ARGV[1])}",
      1,
      "counter",
      60,
    ),
  ).toEqual([1, 1]);
  expect(await c.eval("return redis.call('GET','missing')", 0)).toBeNull();
  expect(await c.eval("return redis.call('SET',KEYS[1],ARGV[1])", 1, "x", "v")).toBe("OK");
});
check("Lua isolation and bounded execution", async (r, { client: c }) => {
  expect(
    await c.eval("return {type(os), type(io), type(loadfile), type(require),type(debug)}", 0),
  ).toEqual(Array(5).fill("nil"));
  await expect(c.eval("while true do end", 0)).rejects.toThrow(/limit exceeded/);
  await expect(c.eval("return redis.call('RESET')", 0)).rejects.toThrow(/not allowed/);
  expect(await c.ping()).toBe("PONG");
});
check("FUNCTION and FCALL use real Lua callbacks", async (r, { client: c }) => {
  const code =
    "#!lua name=mathlib\nredis.register_function('add', function(keys,args) return redis.call('INCRBY',keys[1],args[1]) end)";
  expect(await c.function("LOAD", code)).toBe("mathlib");
  expect(await c.fcall("add", 1, "value", "3")).toBe(3);
  expect((await c.function("LIST"))[0].library_name).toBe("mathlib");
  expect(await c.function("DELETE", "mathlib")).toBe("OK");
  await expect(c.fcall("add", 1, "value", "3")).rejects.toThrow(/not found/);
});

test("scripting can be disabled for all script entry points", () =>
  withServer(
    async ({ client: c }) => {
      await expect(c.eval("return 1", 0)).rejects.toThrow(/disabled/);
      await expect(c.script("LOAD", "return 1")).rejects.toThrow(/disabled/);
      await expect(c.function("LIST")).rejects.toThrow(/disabled/);
      expect(await c.ping()).toBe("PONG");
    },
    { scripting: false },
  ));
check("integer replies can feed another redis.call", async (r, { client: c }) => {
  expect(await c.eval("local n=redis.call('incr','n');return redis.call('incrby','m',n)", 0)).toBe(1);
  await expect(c.eval("return {err='ERR\\r\\n+bad message'}", 0)).rejects.toThrow();
  expect(await c.ping()).toBe("PONG");
});

check("Lua cjson round-trips null, nested arrays, booleans and UTF-8", async (r, { client: c }) => {
  const json = JSON.stringify({ list: ["하나", null, false], n: 4 });
  const out = await c.eval("local v=cjson.decode(ARGV[1]);v.n=v.n+1;return cjson.encode(v)", 0, json);
  expect(JSON.parse(String(out))).toEqual({ list: ["하나", null, false], n: 5 });
  await expect(c.eval("return cjson.decode('oops')", 0)).rejects.toThrow(/invalid JSON/);
  await expect(c.eval("local t={}; t.t=t; return cjson.encode(t)", 0)).rejects.toThrow(/nested/);
  expect(await c.ping()).toBe("PONG");
});
