import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { RedisClient } from "bun";
import { startHarness, closeHarness, type Harness } from "../helpers/server-harness";

/**
 * Differential test (§8): replay the same command sequence against a real
 * Redis and against bundis with the stock client, and deep-compare the JS
 * values it returns. This is what pins the wire-shape hypotheses (RESP3
 * doubles, WITHSCORES pair form, LPOP count on a missing key) to ground truth
 * instead of documentation guesses.
 *
 * Opt-in: set REDIS_URL (e.g. redis://127.0.0.1:6379) — skipped otherwise.
 * A random prefix isolates this run. Never flush a database selected by the environment.
 */

const REDIS_URL = process.env.BUNDIS_TEST_REDIS_URL ?? process.env.REDIS_URL;
const prefix = "bundis-" + crypto.randomUUID() + ":";
const touched = new Set<string>();

const SEQUENCE: Array<[string, string[]]> = [
  ["RPUSH", ["dt:l", "b", "c"]],
  ["LPUSH", ["dt:l", "a"]],
  ["LRANGE", ["dt:l", "0", "-1"]],
  ["LRANGE", ["dt:l", "-2", "-1"]],
  ["LRANGE", ["dt:missing", "0", "-1"]],
  ["LLEN", ["dt:l"]],
  ["LLEN", ["dt:missing"]],
  ["LINDEX", ["dt:l", "-1"]],
  ["LINDEX", ["dt:l", "9"]],
  ["LPOP", ["dt:l"]],
  ["RPOP", ["dt:l", "2"]],
  ["LPOP", ["dt:l"]],
  ["LPOP", ["dt:missing"]],
  ["LPOP", ["dt:missing", "2"]],
  ["EXISTS", ["dt:l"]],
  ["TYPE", ["dt:l"]],
  ["ZADD", ["dt:z", "1", "b", "1", "a", "0.5", "c"]],
  ["ZADD", ["dt:z", "CH", "2", "a", "3", "d"]],
  ["ZADD", ["dt:z", "NX", "9", "a"]],
  ["ZADD", ["dt:z", "XX", "CH", "9", "nope"]],
  ["ZADD", ["dt:z", "GT", "CH", "1", "a"]],
  ["ZADD", ["dt:z", "INCR", "1.5", "a"]],
  ["ZADD", ["dt:z", "NX", "INCR", "1", "a"]],
  ["ZCARD", ["dt:z"]],
  ["ZSCORE", ["dt:z", "a"]],
  ["ZSCORE", ["dt:z", "nope"]],
  ["ZRANK", ["dt:z", "b"]],
  ["ZRANK", ["dt:z", "nope"]],
  ["ZRANGE", ["dt:z", "0", "-1"]],
  ["ZRANGE", ["dt:z", "0", "-1", "WITHSCORES"]],
  ["ZREVRANGE", ["dt:z", "0", "1", "WITHSCORES"]],
  ["ZRANGEBYSCORE", ["dt:z", "(0.5", "+inf"]],
  ["ZRANGEBYSCORE", ["dt:z", "-inf", "+inf", "WITHSCORES", "LIMIT", "1", "2"]],
  ["ZRANGEBYSCORE", ["dt:missing", "-inf", "+inf"]],
  ["ZREM", ["dt:z", "a", "nope"]],
  ["ZREM", ["dt:z", "b", "c", "d"]],
  ["EXISTS", ["dt:z"]],
  ["TYPE", ["dt:z"]],
  ...`SET dt:str abcdef
GETEX dt:str
EXPIRETIME dt:str
PEXPIRETIME dt:str
SETRANGE dt:str 1 BC
GETRANGE dt:str 1 -2
SUBSTR dt:str 0 0
COPY dt:str dt:copy
RENAMENX dt:copy dt:str
RENAME dt:copy dt:moved
LCS dt:str dt:moved IDX WITHMATCHLEN
TOUCH dt:moved dt:str dt:missing
SETBIT dt:bits 10 1
GETBIT dt:bits 10
BITPOS dt:bits 1
BITCOUNT dt:bits
BITOP NOT dt:not dt:bits
BITFIELD dt:not GET u8 0 INCRBY i8 8 1
HSET dt:h a val
HSTRLEN dt:h a
HRANDFIELD dt:h 1 WITHVALUES
HSCAN dt:h 0
RPUSHX dt:l z
LPUSH dt:l a b c
LPUSHX dt:l a
LINSERT dt:l BEFORE a x
LREM dt:l -1 a
LSET dt:l -1 a
LPOS dt:l a COUNT 0
LTRIM dt:l 0 2
SORT dt:l ALPHA
LMOVE dt:l dt:l2 LEFT RIGHT
BLMOVE dt:l dt:l2 RIGHT LEFT 1
RPOPLPUSH dt:l dt:l2
BRPOPLPUSH dt:l2 dt:l 1
LMPOP 2 dt:l dt:l2 LEFT COUNT 2
BLMPOP 1 1 dt:l2 RIGHT COUNT 2
RPUSH dt:l a b
BLPOP dt:l 1
BRPOP dt:l 1
SADD dt:s a
SADD dt:s2 b
SSCAN dt:s 0
SMISMEMBER dt:s a b
SUNIONSTORE dt:dest dt:s dt:s2
SINTER dt:dest dt:s
SINTERSTORE dt:inter dt:dest dt:s
SINTERCARD 2 dt:s dt:s2
SDIFF dt:dest dt:s
SDIFFSTORE dt:diff dt:dest dt:s
SMOVE dt:s dt:s2 a
ZADD dt:z 0 a 0 b 0 c
ZLEXCOUNT dt:z [a (c
ZRANGEBYLEX dt:z - +
ZREVRANGEBYLEX dt:z + -
ZRANGESTORE dt:z2 dt:z 0 1
ZINCRBY dt:z 2 a
ZREVRANGEBYSCORE dt:z +inf 0 WITHSCORES
ZMSCORE dt:z a b missing
ZCOUNT dt:z -inf (2
ZREVRANK dt:z a WITHSCORE
ZRANK dt:z a WITHSCORE
ZINTER 2 dt:z dt:z2 WITHSCORES
ZINTERCARD 2 dt:z dt:z2
ZINTERSTORE dt:zt 2 dt:z dt:z2
ZUNION 2 dt:z dt:z2 WEIGHTS 2 1 WITHSCORES
ZUNIONSTORE dt:zt 2 dt:z dt:z2
ZDIFF 2 dt:z dt:z2
ZDIFFSTORE dt:zd 2 dt:z dt:z2
ZSCAN dt:zd 0
ZRANDMEMBER dt:zd 1 WITHSCORES
ZREMRANGEBYSCORE dt:zt 2 +inf
ZREMRANGEBYLEX dt:z2 [a [a
ZREMRANGEBYRANK dt:z2 0 2
ZPOPMAX dt:z
ZPOPMIN dt:z 1
ZMPOP 1 dt:z MAX
BZMPOP 1 1 dt:zd MIN COUNT 2
BZPOPMAX dt:zt 1
BZPOPMIN dt:zt 1
GEOADD dt:g 13.361389 38.115556 Palermo 15.087269 37.502669 Catania
GEOHASH dt:g Palermo Catania
GEODIST dt:g Palermo Catania km
GEOPOS dt:g Palermo Catania
GEOSEARCH dt:g FROMMEMBER Palermo BYRADIUS 300 km ASC WITHDIST WITHCOORD WITHHASH
GEOSEARCHSTORE dt:box dt:g FROMMEMBER Palermo BYBOX 300 300 km
PFADD dt:pf a b c
PFADD dt:pf2 b d
PFMERGE dt:pf3 dt:pf dt:pf2
PFCOUNT dt:pf3
XADD dt:x 1-0 a hello
XADD dt:x 2-0 b world
XLEN dt:x
XRANGE dt:x - +
XREVRANGE dt:x + - COUNT 1
XREAD STREAMS dt:x 0
XGROUP CREATE dt:x g 0
XREADGROUP GROUP g user STREAMS dt:x >
XPENDING dt:x g
XINFO GROUPS dt:x
XCLAIM dt:x g user2 0 1-0 JUSTID
XAUTOCLAIM dt:x g user2 0 0 JUSTID
XACK dt:x g 1-0 2-0
XTRIM dt:x MAXLEN 1
XDEL dt:x 2-0
XSETID dt:x 3-0
SPUBLISH dt:shard hi`
    .split("\n")
    .map((line): [string, string[]] => {
      const [name, ...args] = line.split(" ");
      return [name!, args];
    }),
  ["PFADD", ["dt:many", ...Array.from({ length: 2000 }, (_, i) => String(i))]],
  ["PFCOUNT", ["dt:many"]],
  ["EVAL", ["return redis.call('INCR',KEYS[1])", "1", "dt:eval"]],
];

const REDIS8_SEQUENCE = `SET dt:expiry example PXAT 4102444800789
EXPIRETIME dt:expiry
PEXPIRETIME dt:expiry
EXPIRE dt:expiry 86400 XX LT
EXPIRE dt:expiry 60 XX GT
GETEX dt:expiry PERSIST
TTL dt:expiry
SET dt:expiry conflict NX GET
GETDEL dt:expiry
MSET dt:m1 10 dt:m2 -1
INCR dt:m1
INCRBY dt:m1 3
INCRBYFLOAT dt:m1 0.75
DECR dt:m2
DECRBY dt:m2 4
HSET dt:m3 field value
MGET dt:m1 dt:m2 dt:m3
WATCH dt:m1
MULTI
INCR dt:m2
GET dt:m1
EXEC
HSETEX dt:hash PXAT 4102444800789 FIELDS 2 a 1 b 2
HPEXPIRETIME dt:hash FIELDS 3 a b c
HEXPIRETIME dt:hash FIELDS 1 a
HINCRBY dt:hash a 1
HPEXPIRETIME dt:hash FIELDS 1 a
HSETEX dt:hash KEEPTTL FIELDS 1 b 3
HGETEX dt:hash PERSIST FIELDS 1 b
HTTL dt:hash FIELDS 2 b c
HPEXPIRE dt:hash 2000 NX FIELDS 2 a b
HPERSIST dt:hash FIELDS 3 a b c
HEXPIREAT dt:hash 1 FIELDS 1 a
HGETDEL dt:hash FIELDS 2 a b
EXISTS dt:hash
HSET dt:hf a 1
HSCAN dt:hf 0 NOVALUES
HEXPIRE dt:hf 60 FIELDS 1 a
HPEXPIREAT dt:hf 4102444800789 GT FIELDS 1 a
HPEXPIRETIME dt:hf FIELDS 1 a
HGETEX dt:hf FIELDS 1 a
HDEL dt:hf a`
  .split("\n")
  .map((line): [string, string[]] => {
    const [cmd, ...args] = line.split(" ");
    return [cmd!, args];
  });
describe.skipIf(!REDIS_URL)("differential: real Redis vs bundis", () => {
  let h: Harness;
  let real: RedisClient;
  beforeEach(async () => {
    h = await startHarness();
    real = new RedisClient(REDIS_URL!);
    await real.connect();
  });
  afterEach(async () => {
    try {
      if (real?.connected && touched.size) await real.send("DEL", [...touched]);
    } finally {
      real?.close();
      if (h) closeHarness(h);
    }
  });

  test("identical command sequence yields identical client JS values", async () => {
    const sequence =
      process.env.BUNDIS_TEST_REDIS8 === "1" ? SEQUENCE.concat(REDIS8_SEQUENCE) : SEQUENCE;
    for (const [cmd, raw] of sequence) {
      const args = raw.map((v) => {
        if (!v.startsWith("dt:")) return v;
        touched.add(prefix + v);
        return prefix + v;
      });
      const fromBundis = await h.client.send(cmd, args).then(
        (v) => ({ ok: v }),
        (e: Error) => ({ err: String(e) }),
      );
      const fromRedis = await real.send(cmd, args).then(
        (v) => ({ ok: v }),
        (e: Error) => ({ err: String(e) }),
      );
      expect({ cmd, reply: fromRedis }).toHaveProperty("reply.ok");
      expect({ cmd, args, reply: fromBundis }).toEqual({ cmd, args, reply: fromRedis });
    }
  });
  test("errors and state after rejected writes match Redis", async () => {
    const key = prefix + "invalid",
      target = prefix + "target";
    touched.add(key);
    touched.add(target);
    const failures: [string, string[]][] = [
      ["GET", [key, key]],
      ["SET", [key, "bad", "EX", "0"]],
      ["SET", [key, "bad", "XX", "NX"]],
      ["INCR", [key]],
      ["HSET", [key, "f", "bad"]],
      ["LPUSH", [key, "bad"]],
      ["SMEMBERS", [key]],
      ["ZRANGE", [key, "0", "-1"]],
      ["XADD", [key, "*", "f", "bad"]],
      ["LMOVE", [target, key, "RIGHT", "LEFT"]],
      ["RENAME", [key + "-missing", key]],
    ];
    const run = async (c: RedisClient) => {
      await c.set(key, "9223372036854775807");
      await c.rpush(target, "item");
      const errors: (string | null)[] = [];
      for (const [name, args] of failures) {
        const message = await c.send(name, args).then(
          () => null,
          (e: Error) => e.message,
        );
        expect({ name, message }).toMatchObject({ message: expect.any(String) });
        errors.push(message);
      }
      return { errors, value: await c.get(key), list: await c.lrange(target, 0, -1) };
    };
    expect(await run(h.client)).toEqual(await run(real));
  });
  test.skipIf(process.env.BUNDIS_TEST_REDIS8 !== "1")(
    "Redis 8 restores DUMP payloads, including field TTLs and stream PELs",
    async () => {
      const run = (...args: string[]) => h.client.send(args[0]!, args.slice(1));
      await run("SET", "s", "string");
      await run("HSET", "h", "f", "value", "f2", "v2");
      await run("HSETEX", "ht", "EX", "60", "FIELDS", "1", "a", "b");
      await run("SADD", "set", "one");
      await run("RPUSH", "l", "a", "b");
      await run("ZADD", "z", "1.25", "member");
      await run("XADD", "x", "1-0", "f", "v");
      await run("XGROUP", "CREATE", "x", "g", "0");
      await run("XREADGROUP", "GROUP", "g", "c", "STREAMS", "x", ">");
      for (const [name, cmd, ...args] of [
        ["s", "GET"],
        ["l", "LRANGE", "0", "-1"],
        ["set", "SMEMBERS"],
        ["h", "HGETALL"],
        ["ht", "HPEXPIRETIME", "FIELDS", "1", "a"],
        ["z", "ZRANGE", "0", "-1", "WITHSCORES"],
        ["x", "XRANGE", "-", "+"],
        ["x", "XPENDING", "g"],
      ] as [string, string, ...string[]][]) {
        const key = prefix + name;
        touched.add(key);
        const data = await rawDump(h.port, name);
        expect(await real.send("RESTORE", [key, "0", data as unknown as string, "REPLACE"])).toBe("OK");
        expect(await real.send(cmd, [key, ...args])).toEqual(await run(cmd, name, ...args));
      }
    },
  );
});

// Bun 1.4.5 decodes DUMP as UTF-8. Read the binary RESP bulk reply directly.
function rawDump(port: number, key: string): Promise<Buffer> {
  return new Promise((resolve, reject) => {
    let data = Buffer.alloc(0);
    Bun.connect({
      hostname: "127.0.0.1",
      port,
      socket: {
        open(sock) {
          sock.write("DUMP " + key + "\r\n");
        },
        data(sock, chunk) {
          data = Buffer.concat([data, chunk]);
          const end = data.indexOf("\r\n");
          if (end < 0) return;
          if (data[0] !== 36) {
            reject(new Error(data.toString()));
            sock.end();
            return;
          }
          const n = Number(data.subarray(1, end).toString());
          if (data.length >= end + 4 + n) {
            resolve(data.subarray(end + 2, end + 2 + n));
            sock.end();
          }
        },
        error(_, error) {
          reject(error);
        },
      },
    }).catch(reject);
  });
}
