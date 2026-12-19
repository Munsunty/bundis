import { expect, test } from "bun:test";
import type { RedisClient } from "bun";
import { Rdb, checksum } from "../../src/commands/dump";
import { withServer } from "../helpers/server-harness";

/**
 * RESTORE reads back what DUMP writes. With Bun 1.5 `dump()` returns the bytes
 * as a Buffer, so the stock client can move a key without a raw socket.
 */

const BIN = Buffer.from([0xff, 0x00, 0x0d, 0x0a, 0x80, 0x41]);
const run = (c: RedisClient, name: string, ...args: (string | Buffer)[]) => c.send(name, args);
const copy = async (c: RedisClient, from: string, to: string, ...options: string[]) =>
  run(c, "RESTORE", to, "0", (await c.dump(from))!, ...options);
const refusal = (p: Promise<unknown>) =>
  p.then(
    () => "no error",
    (e: Error) => e.message,
  );

/** A payload with a valid footer around any body, to reach the object parser. */
function sealed(body: Uint8Array, version = 11): Buffer {
  const data = Buffer.concat([body, Uint8Array.of(version, 0)]);
  const tail = Buffer.alloc(8);
  tail.writeBigUInt64LE(checksum(data));
  return Buffer.concat([data, tail]);
}

test("DUMP and RESTORE round-trip every type, bytes included", () =>
  withServer(async ({ client: c }) => {
    await c.set("s", BIN);
    await run(c, "RPUSH", "l", "a", BIN, "a");
    await run(c, "SADD", "set", "one", BIN);
    await run(c, "ZADD", "z", "1.25", "a", "-3", BIN, "+inf", "top");
    await run(c, "HSET", "h", "f", BIN, BIN, "v");
    for (const key of ["s", "l", "set", "z", "h"]) expect(await copy(c, key, key + "2")).toBe("OK");

    expect(await c.get("s2", { buffer: true })).toEqual(BIN);
    expect(await c.send("LRANGE", ["l2", "0", "-1"], { buffer: true })).toEqual([
      Buffer.from("a"),
      BIN,
      Buffer.from("a"),
    ]);
    const members = (await c.send("SMEMBERS", ["set2"], { buffer: true })) as Buffer[];
    expect(members.sort(Buffer.compare)).toEqual([Buffer.from("one"), BIN]);
    expect(await c.send("ZRANGE", ["z2", "0", "-1", "WITHSCORES"], { buffer: true })).toEqual(
      await c.send("ZRANGE", ["z", "0", "-1", "WITHSCORES"], { buffer: true }),
    );
    expect(await c.zscore("z2", "top")).toBe(Infinity);
    expect(await c.send("HGET", ["h2", "f"], { buffer: true })).toEqual(BIN);
    expect(await run(c, "HGET", "h2", BIN)).toBe("v");
    expect(await c.send("TYPE", ["z2"])).toBe("zset");
    expect(await c.ttl("s2")).toBe(-1);
  }));

test("a stream keeps its entries, last ID, groups and pending deliveries", () =>
  withServer(async ({ client: c }) => {
    await run(c, "XADD", "x", "1-1", "f", "v", "bin", BIN);
    await run(c, "XADD", "x", "2-0", "f", "w");
    await run(c, "XADD", "x", "3-0", "f", "gone");
    await run(c, "XDEL", "x", "3-0");
    await run(c, "XGROUP", "CREATE", "x", "g", "0");
    await run(c, "XGROUP", "CREATE", "x", "idle", "$");
    await run(c, "XREADGROUP", "GROUP", "g", "worker", "COUNT", "1", "STREAMS", "x", ">");
    expect(await copy(c, "x", "x2")).toBe("OK");

    for (const args of [
      ["XRANGE", "-", "+"],
      ["XLEN"],
      ["XPENDING", "g"],
      ["XPENDING", "idle"],
    ] as [string, ...string[]][]) {
      const [name, ...rest] = args;
      expect(await c.send(name, ["x2", ...rest], { buffer: true })).toEqual(
        await c.send(name, ["x", ...rest], { buffer: true }),
      );
    }
    // The last ID survives a deleted tail entry: 3-0 cannot be issued again.
    expect(await refusal(run(c, "XADD", "x2", "3-0", "f", "v"))).toContain("equal or smaller");
    // The group resumes where it stopped, and the pending entry can be acknowledged.
    const next = async (key: string) =>
      ((await run(c, "XREADGROUP", "GROUP", "g", "worker", "STREAMS", key, ">")) as Record<string, unknown>)[key];
    expect(await next("x2")).toEqual([["2-0", ["f", "w"]]]);
    expect(await next("x")).toEqual([["2-0", ["f", "w"]]]);
    expect(await run(c, "XACK", "x2", "g", "1-1")).toBe(1);
  }));

test("a hash keeps its field deadlines, and they still fire", () =>
  withServer(async ({ client: c }) => {
    const far = Date.now() + 120_000,
      near = Date.now() + 250;
    await run(c, "HSET", "h", "plain", "1");
    await run(c, "HSETEX", "h", "PXAT", String(far), "FIELDS", "1", "far", "2");
    await run(c, "HSETEX", "h", "PXAT", String(near), "FIELDS", "1", "near", "3");
    const payload = (await c.dump("h"))!;
    expect(await run(c, "RESTORE", "h2", "0", payload)).toBe("OK");
    expect(await run(c, "HPEXPIRETIME", "h2", "FIELDS", "3", "plain", "far", "near")).toEqual([-1, far, near]);
    await Bun.sleep(400);
    expect(await run(c, "HMGET", "h2", "plain", "far", "near")).toEqual(["1", "2", null]);
    // Restored later, the field that has expired meanwhile is left out.
    expect(await run(c, "RESTORE", "h3", "0", payload)).toBe("OK");
    expect(await run(c, "HKEYS", "h3")).toEqual(expect.arrayContaining(["plain", "far"]));
    expect(await c.hlen("h3")).toBe(2);
  }));

test("ttl is relative, absolute with ABSTTL, and a past one leaves no key", () =>
  withServer(async ({ client: c }) => {
    await c.set("s", "v");
    const payload = (await c.dump("s"))!;
    expect(await run(c, "RESTORE", "rel", "60000", payload)).toBe("OK");
    const left = await c.pttl("rel");
    expect(left).toBeGreaterThan(50_000);
    expect(left).toBeLessThanOrEqual(60_000);

    const at = Date.now() + 90_000;
    expect(await run(c, "RESTORE", "abs", String(at), payload, "ABSTTL")).toBe("OK");
    expect(await c.pexpiretime("abs")).toBe(at);

    expect(await run(c, "RESTORE", "past", "1", payload, "ABSTTL")).toBe("OK");
    expect(await c.exists("past")).toBe(false);
    // With REPLACE the old key goes too, as Redis does.
    expect(await run(c, "RESTORE", "rel", "1", payload, "ABSTTL", "REPLACE")).toBe("OK");
    expect(await c.exists("rel")).toBe(false);
  }));

test("an existing key needs REPLACE, which also changes type and drops the old ttl", () =>
  withServer(async ({ client: c }) => {
    await run(c, "RPUSH", "l", "a", "b");
    await c.set("target", "old", "EX", 100);
    expect(await refusal(copy(c, "l", "target"))).toBe("BUSYKEY Target key name already exists.");
    expect(await c.get("target")).toBe("old");
    expect(await copy(c, "l", "target", "replace")).toBe("OK");
    expect(await run(c, "LRANGE", "target", "0", "-1")).toEqual(["a", "b"]);
    expect(await c.ttl("target")).toBe(-1);
    // Queued in a transaction like any other write.
    const payload = (await c.dump("l"))!;
    await run(c, "MULTI");
    await run(c, "RESTORE", "queued", "0", payload);
    expect(await run(c, "EXEC")).toEqual(["OK"]);
    expect(await c.llen("queued")).toBe(2);
  }));

test("damaged, foreign and malformed payloads are refused without touching the key", () =>
  withServer(async ({ client: c }) => {
    await c.set("s", "value");
    await c.set("keep", "mine");
    const good = (await c.dump("s"))!;
    const wrong = "ERR DUMP payload version or checksum are wrong";
    const bad = "ERR Bad data format";
    const str = (text: string) => Buffer.concat([Uint8Array.of(text.length), Buffer.from(text)]);

    const flipped = Buffer.from(good);
    flipped[2]! ^= 1;
    const cases: [string, Buffer, string][] = [
      ["a flipped byte", flipped, wrong],
      ["a missing footer", good.subarray(0, 6), wrong],
      ["a newer RDB version", sealed(Buffer.concat([Uint8Array.of(0), str("v")]), 99), wrong],
      ["a listpack hash from Redis", sealed(Buffer.concat([Uint8Array.of(16), str("x")])), bad],
      ["an integer-encoded string", sealed(Uint8Array.of(0, 0xc0, 5)), bad],
      ["a string shorter than its length", sealed(Buffer.concat([Uint8Array.of(0, 10), Buffer.from("abc")])), bad],
      ["bytes after the object", sealed(Buffer.concat([Uint8Array.of(0), str("v"), Uint8Array.of(7)])), bad],
      ["an empty list", sealed(Uint8Array.of(1, 0)), bad],
      ["a score that is not a number", sealed(Buffer.concat([Uint8Array.of(5, 1), str("m"), Buffer.alloc(8, 0xff)])), bad],
      ["a count larger than the payload", sealed(Uint8Array.of(2, 0x80, 0xff, 0xff, 0xff, 0xff)), bad],
    ];
    for (const [what, payload, message] of cases) {
      expect([what, await refusal(run(c, "RESTORE", "keep", "0", payload, "REPLACE"))]).toEqual([what, message]);
    }
    expect(await c.get("keep")).toBe("mine");

    const args: [string[], RegExp][] = [
      [["-1"], /Invalid TTL value, must be >= 0/],
      [["soon"], /not an integer/],
      [["0", "NOPE"], /syntax error/],
      [["0", "IDLETIME"], /syntax error/],
      [["0", "IDLETIME", "5", "FREQ", "5"], /syntax error/],
      [["0", "IDLETIME", "-1"], /Invalid IDLETIME value/],
      [["0", "FREQ", "256"], /Invalid FREQ value/],
    ];
    for (const [[ttl, ...options], message] of args) {
      expect(await refusal(run(c, "RESTORE", "new", ttl!, good, ...options))).toMatch(message);
    }
    expect(await refusal(run(c, "RESTORE", "new", "0"))).toMatch(/wrong number of arguments/);
    expect(await c.exists("new")).toBe(false);
    // Eviction hints are accepted and ignored.
    expect(await run(c, "RESTORE", "new", "0", good, "IDLETIME", "5")).toBe("OK");
    expect(await run(c, "RESTORE", "new", "0", good, "FREQ", "7", "REPLACE")).toBe("OK");
    expect(await c.get("new")).toBe("value");
  }));

test("a stream node in Redis's shared layout restores: deltas, shared fields, deleted entries", () =>
  withServer(async ({ client: c }) => {
    // One listpack for three entries, the way Redis packs them: IDs as deltas
    // from the node's master ID 5-0, field names shared with the master entry,
    // small integers and short strings in their compact encodings.
    const int = (n: number) => (n < 128 ? [n, 1] : [0xc0 | (n >> 8), n & 255, 2]);
    const text = (s: string) => [0x80 | s.length, ...Buffer.from(s), 1 + s.length];
    const elements = [
      ...[int(2), int(1), int(1), text("f"), int(0)], // master: 2 live, 1 deleted, fields ["f"]
      ...[int(2), int(0), int(1), text("a"), int(4)], // 5-1, same fields
      ...[int(3), int(1), int(0), text("gone"), int(4)], // 6-0, deleted
      ...[int(0), int(300), int(3), int(2), text("x"), int(1), text("y"), text("z"), int(8)], // 305-3, own fields
    ].flat();
    const listpack = Buffer.from([0, 0, 0, 0, 0, 0, ...elements, 255]);
    listpack.writeUInt32LE(listpack.length);
    listpack.writeUInt16LE(19, 4);
    const master = Buffer.alloc(16);
    master.writeBigUInt64BE(5n, 0);

    const w = new Rdb();
    w.byte(21);
    w.len(1);
    w.str(master);
    w.str(listpack);
    w.len(2); // entries
    for (const n of [305, 3, 5, 1, 6, 0]) w.len(n); // last ID, first ID, highest deleted ID
    w.len(3); // entries ever added
    w.len(0); // consumer groups
    expect(await run(c, "RESTORE", "x", "0", w.finish())).toBe("OK");
    expect(await run(c, "XRANGE", "x", "-", "+")).toEqual([
      ["5-1", ["f", "a"]],
      ["305-3", ["x", "1", "y", "z"]],
    ]);
    expect(await refusal(run(c, "XADD", "x", "305-3", "f", "v"))).toContain("equal or smaller");
  }));

test("a stream value at the size where the trailing length widens still round-trips", () =>
  withServer(async ({ client: c }) => {
    // 5 header bytes + 16378 = 16383, which Redis already writes in three bytes.
    for (const size of [16377, 16378, 16379]) {
      const value = "v".repeat(size);
      await run(c, "XADD", "wide" + size, "1-0", "f", value);
      expect(await copy(c, "wide" + size, "copy" + size)).toBe("OK");
      expect(await run(c, "XRANGE", "copy" + size, "-", "+")).toEqual([["1-0", ["f", value]]]);
    }
  }));
