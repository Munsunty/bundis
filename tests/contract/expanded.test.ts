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

check("invalid arity is rejected during MULTI, not after writing", async (r) => {
  await r("MULTI");
  await r("SET", "effect", 1);
  await expect(r("GET", "a", "b")).rejects.toThrow(/wrong number/);
  await expect(r("EXEC")).rejects.toThrow(/EXECABORT/);
  expect(await r("GET", "effect")).toBeNull();
});
test("RESET clears authentication and name", () =>
  withServer(
    async ({ client: c }) => {
      await c.send("CLIENT", ["SETNAME", "app"]);
      await c.send("RESET", []);
      await expect(c.get("a")).rejects.toThrow(/NOAUTH/);
      await c.send("AUTH", ["pw"]);
      expect(await c.send("CLIENT", ["GETNAME"])).toBeNull();
    },
    { password: "pw" },
  ));
check("PUBSUB on a subscriber leaves the connection usable", async (r, h) => {
  const sub = await h.makeClient();
  await sub.subscribe("news", () => {});
  const pubsub = (sub as unknown as { pubsub: (...args: string[]) => Promise<unknown> }).pubsub;
  expect(await pubsub.call(sub, "NUMSUB", "news")).toEqual(["news", 1]);
  expect(await sub.ping()).toBe("PONG");
  expect(await r("PUBLISH", "news", "ok")).toBe(1);
});
check("native GETEX, key discovery and EXPIRETIME", async (r, { client: c }) => {
  await c.set("x", "val");
  const at = Math.floor(Date.now() / 1000) + 100;
  expect(await c.getex("x", "EXAT", at)).toBe("val");
  expect(await c.expiretime("x")).toBe(at);
  expect(await c.pexpiretime("x")).toBe(at * 1000);
  expect(await r("COPY", "x", "q")).toBe(1);
  expect(await r("RENAMENX", "q", "x")).toBe(0);
  await r("RENAME", "q", "z");
  expect(await c.keys("[xz]")).toEqual(["x", "z"]);
  const [cursor, first] = await c.scan("0", "COUNT", 1);
  expect(first).toEqual(["x"]);
  expect(cursor).not.toBe("0");
  await c.del("x");
  expect(await c.scan(cursor)).toEqual(["0", ["z"]]);
  expect(await r("TOUCH", "x", "z")).toBe(1);
  expect(await c.randomkey()).toBe("z");
  expect(await c.getex("z", "PERSIST")).toBe("val");
  expect(await c.ttl("z")).toBe(-1);
});
check("field TTL is preserved on increment and reset on overwrite", async (r, { client: c }) => {
  await c.hsetex("h", "EX", 60, "FIELDS", 2, "a", "3", "b", "hi");
  expect(await c.hstrlen("h", "b")).toBe(2);
  await c.hincrby("h", "a", 1);
  await c.hset("h", "b", "hello");
  expect(await r("HTTL", "h", "FIELDS", 3, "a", "b", "c")).toEqual([60, -1, -2]);
  expect(await r("HEXPIRE", "h", 99, "NX", "FIELDS", 2, "a", "b")).toEqual([0, 1]);
  expect(await r("HGETEX", "h", "PERSIST", "FIELDS", 2, "a", "b")).toEqual(["4", "hello"]);
  expect(await r("HGETDEL", "h", "FIELDS", 1, "b")).toEqual(["hello"]);
  expect(await r("HPEXPIRE", "h", 15, "FIELDS", 1, "a")).toEqual([1]);
  await Bun.sleep(35);
  expect(await c.exists("h")).toBe(false);
});
check("set operations use byte identity and handle destination overlap", async (r, { client: c }) => {
  await c.sadd("a", "v", "w");
  await c.sadd("b", "v", "x");
  expect(await r("SINTERCARD", 2, "a", "b")).toBe(1);
  expect(await r("SMISMEMBER", "a", "w", "x")).toEqual([1, 0]);
  expect(await c.sdiff("a", "b")).toEqual(["w"]);
  expect(await c.sunionstore("a", "a", "b")).toBe(3);
  expect(await c.smove("a", "b", "w")).toBe(true);
  expect(await r("SSCAN", "b", 0, "MATCH", "w")).toEqual(["0", ["w"]]);
});
check("list edits, TTL and moves", async (r, { client: c }) => {
  await c.rpush("l", "a", "a", "b");
  await c.expire("l", 100);
  expect(await r("LINSERT", "l", "BEFORE", "b", "x")).toBe(4);
  expect(await r("LPOS", "l", "a", "COUNT", 0)).toEqual([0, 1]);
  expect(await r("LREM", "l", -1, "a")).toBe(1);
  await c.lset("l", -1, "c");
  await c.ltrim("l", 1, -1);
  expect(await c.lmove("l", "dest", "LEFT", "RIGHT")).toBe("x");
  expect(await c.ttl("l")).toBeGreaterThan(90);
  expect(await r("LMPOP", 2, "l", "dest", "RIGHT", "COUNT", 3)).toEqual(["l", ["c"]]);
});
check("blocking pops wait for producers without blocking the server", async (r, h) => {
  const sub = await h.makeClient();
  const pending = sub.blpop("foo", "bar", 1);
  await Bun.sleep(10);
  await r("RPUSH", "bar", "value");
  expect(await pending).toEqual(["bar", "value"]);
  expect(await sub.brpop("foo", 0.02)).toBeNull();
  const z = sub.bzpopmax("z", 1);
  await Bun.sleep(10);
  await r("ZADD", "z", 2, "m");
  expect(await z).toEqual(["z", "m", 2]);
  await r("MULTI");
  await r("BLPOP", "missing", 0);
  expect(await r("EXEC")).toEqual([null]);
});
check("rank, score, algebra, and pop reply shapes", async (r, { client: c }) => {
  await r("ZADD", "z", 1, "a", 2, "b", 3, "c");
  expect(await c.zincrby("z", 2, "b")).toBe(4);
  expect(await r("ZREVRANK", "z", "c", "WITHSCORE")).toEqual([1, 3]);
  expect(await r("ZRANGE", "z", 4, "(1", "BYSCORE", "REV", "WITHSCORES")).toEqual([
    ["b", 4],
    ["c", 3],
  ]);
  expect(await r("ZRANGESTORE", "z2", "z", 0, 1)).toBe(2);
  expect(await r("ZINTER", 2, "z", "z2", "WEIGHTS", 2, 1, "WITHSCORES")).toEqual([
    ["a", 3],
    ["c", 9],
  ]);
  expect(await r("ZDIFF", 2, "z", "z2")).toEqual(["b"]);
  expect(await r("ZCOUNT", "z", "(1", "+inf")).toBe(2);
  expect(await c.zpopmax("z")).toEqual(["b", 4]);
  expect(await c.zpopmin("z", 1)).toEqual([["a", 1]]);
  expect(await r("ZMPOP", 1, "z", "MAX")).toEqual(["z", [["c", 3]]]);
});

check("absolute and millisecond expirations, conditional hash writes", async (r, { client: c }) => {
  const sec = Math.floor(Date.now() / 1000) + 120;
  await c.set("s", "text");
  await c.expireat("s", sec);
  expect(await c.pttl("s")).toBeGreaterThan(100000);
  expect(await c.pexpireat("s", sec * 1000 + 25)).toBe(1);
  expect(await c.pexpiretime("s")).toBe(sec * 1000 + 25);
  expect(await c.getdel("s")).toBe("text");
  expect(await r("HSETNX", "h", "a", "a")).toBe(1);
  expect(await r("HSETNX", "h", "a", "b")).toBe(0);
  expect(await r("HEXPIREAT", "h", sec, "FIELDS", 1, "a")).toEqual([1]);
  expect(await r("HEXPIRETIME", "h", "FIELDS", 1, "a")).toEqual([sec]);
  expect(await r("HPEXPIREAT", "h", sec * 1000 + 123, "GT", "FIELDS", 1, "a")).toEqual([1]);
  expect((await r("HPTTL", "h", "FIELDS", 1, "a"))[0]).toBeGreaterThan(100000);
  expect(await r("HPERSIST", "h", "FIELDS", 1, "a")).toEqual([1]);
  expect(await r("HPERSIST", "h", "FIELDS", 2, "a", "missing")).toEqual([-1, -2]);
  await c.sadd("set", "member");
  expect(await c.sunion("set", "none")).toEqual(["member"]);
  expect(await c.unlink("h", "set")).toBe(2);
});
check("pub/sub channels on duplicate connections, patterns and shards", async (r, { client: c }) => {
  const sub = await c.duplicate();
  try {
    await sub.send("PSUBSCRIBE", ["ch:*"]);
    expect(await r("PUBSUB", "NUMPAT")).toBe(1);
    await sub.send("PUNSUBSCRIBE", ["ch:*"]);
    expect(await r("PUBSUB", "NUMPAT")).toBe(0);
    await sub.send("SSUBSCRIBE", ["shard"]);
    expect(await r("PUBSUB", "SHARDNUMSUB", "shard")).toEqual(["shard", 1]);
    expect(await c.spublish("shard", "message")).toBe(1);
    expect(await r("PUBLISH", "shard", "message")).toBe(0);
    await sub.send("SUNSUBSCRIBE", ["shard"]);
    expect(await r("PUBSUB", "SHARDNUMSUB", "shard")).toEqual(["shard", 0]);
  } finally {
    sub.close();
  }
});
check("numeric errors leave the previous value intact", async (r, { client: c }) => {
  await c.set("max", "9223372036854775807");
  await expect(c.incr("max")).rejects.toThrow(/overflow/);
  expect(await c.get("max")).toBe("9223372036854775807");
  await c.hset("h", "f", "v");
  expect(await c.mget("h", "max")).toEqual([null, "9223372036854775807"]);
  await expect(r("SET", "max", "oops", "NX", "XX")).rejects.toThrow(/syntax/);
  expect(await r("OBJECT", "REFCOUNT", "h")).toBe(1);
});

check("set stores replace destinations and work with overlapping sources", async (r) => {
  await r("SADD", "a", "one", "two");
  await r("SADD", "b", "two", "three");
  expect(await r("SINTER", "a", "b")).toEqual(["two"]);
  expect(await r("SINTERSTORE", "shared", "a", "b")).toBe(1);
  expect(await r("SDIFFSTORE", "a", "a", "shared")).toBe(1);
  expect(await r("SMEMBERS", "a")).toEqual(["one"]);
  expect(await r("SINTERSTORE", "shared", "a", "b")).toBe(0);
  expect(await r("TYPE", "shared")).toBe("none");
});
check("sorted set aggregations, rank and lex ranges", async (r) => {
  await r("ZADD", "a", 1, "a", 1, "b", 1, "c");
  await r("ZADD", "b", 2, "b", 3, "c", 4, "d");
  expect(await r("ZUNION", 2, "a", "b", "WITHSCORES")).toEqual([
    ["a", 1],
    ["b", 3],
    ["c", 4],
    ["d", 4],
  ]);
  expect(await r("ZUNIONSTORE", "u", 2, "a", "b", "WEIGHTS", 2, 3)).toBe(4);
  expect(await r("ZMSCORE", "u", "a", "c", "missing")).toEqual([2, 11, null]);
  expect(await r("ZINTERCARD", 2, "a", "b", "LIMIT", 1)).toBe(1);
  expect(await r("ZINTERSTORE", "i", 2, "a", "b", "AGGREGATE", "MAX")).toBe(2);
  expect(await r("ZDIFFSTORE", "d", 2, "a", "i")).toBe(1);
  expect(await r("ZRANDMEMBER", "d", 1, "WITHSCORES")).toEqual([["a", 1]]);
  expect(await r("ZLEXCOUNT", "a", "[a", "(c")).toBe(2);
  expect(await r("ZRANGEBYLEX", "a", "(a", "+")).toEqual(["b", "c"]);
  expect(await r("ZREVRANGEBYLEX", "a", "[c", "-", "LIMIT", 1, 2)).toEqual(["b", "a"]);
  expect(await r("ZREVRANGEBYSCORE", "b", "+inf", "(2")).toEqual(["d", "c"]);
  expect(await r("ZREMRANGEBYLEX", "a", "[b", "[c")).toBe(2);
  expect(await r("ZREMRANGEBYRANK", "b", -2, -1)).toBe(2);
  expect(await r("ZREMRANGEBYSCORE", "b", "-inf", 2)).toBe(1);
  expect(await r("TYPE", "b")).toBe("none");
});
check("blocking variants use the first nonempty source and preserve result shapes", async (r) => {
  expect(await r("LPUSHX", "source", "missing")).toBe(0);
  await r("RPUSH", "source", "2");
  expect(await r("RPUSHX", "source", "3")).toBe(2);
  expect(await r("LPUSHX", "source", "1")).toBe(3);
  expect(await r("BLMOVE", "source", "dest", "LEFT", "RIGHT", 1)).toBe("1");
  expect(await r("RPOPLPUSH", "source", "dest")).toBe("3");
  expect(await r("BRPOPLPUSH", "source", "dest", 1)).toBe("2");
  expect(await r("BLMPOP", 1, 2, "source", "dest", "RIGHT", "COUNT", 2)).toEqual(["dest", ["1", "3"]]);
  await r("ZADD", "z", 2, "b", 1, "a", 3, "c");
  expect(await r("BZPOPMIN", "missing", "z", 1)).toEqual(["z", "a", 1]);
  expect(await r("BZMPOP", 1, 2, "empty", "z", "MAX", "COUNT", 2)).toEqual([
    "z",
    [
      ["c", 3],
      ["b", 2],
    ],
  ]);
});
check("hash and zset scans, field sampling and GEO coordinates", async (r) => {
  await r("HSET", "h", "a", "1");
  expect(await r("HSCAN", "h", "0", "NOVALUES")).toEqual(["0", ["a"]]);
  expect(await r("HRANDFIELD", "h", 1, "WITHVALUES")).toEqual([["a", "1"]]);
  await r("ZADD", "z", 1.5, "a");
  expect(await r("ZSCAN", "z", 0)).toEqual(["0", ["a", "1.5"]]);
  await r("GEOADD", "geo", 127, 37, "seoul");
  const [point, missing] = await r("GEOPOS", "geo", "seoul", "unknown");
  expect(point[0]).toBeCloseTo(127, 5);
  expect(point[1]).toBeCloseTo(37, 5);
  expect(missing).toBeNull();
});
check("UNWATCH releases snapshots and QUIT replies before closing", async (r, h) => {
  const b = await h.makeClient();
  await r("WATCH", "watched");
  expect(await r("UNWATCH")).toBe("OK");
  await b.set("watched", "updated");
  await r("MULTI");
  await r("GET", "watched");
  expect(await r("EXEC")).toEqual(["updated"]);
  expect(await b.send("QUIT", [])).toBe("OK");
});
