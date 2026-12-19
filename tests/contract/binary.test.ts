import { afterEach, beforeEach, describe, expect, test } from "bun:test";
import { startHarness, closeHarness, type Harness } from "../helpers/server-harness";
import { ALL_BYTES, TRICKY, LARGE, bytesEqual } from "../fixtures/binary";

/**
 * Binary safety: arbitrary bytes set via the stock client must come back
 * unchanged — including NUL and the CRLF bytes that frame the protocol, and
 * payloads larger than a TCP segment. Bun 1.5 reads them with
 * `{ buffer: true }`, which holds for every bulk string in a reply.
 */

let h: Harness;
beforeEach(async () => {
  h = await startHarness();
});
afterEach(() => closeHarness(h));

const BYTES = Buffer.from(TRICKY);
const raw = { buffer: true } as const;

describe("binary safety", () => {
  test("all 256 byte values survive set → get", async () => {
    await h.client.set("all", Buffer.from(ALL_BYTES));
    const got = await h.client.get("all", raw);
    expect(got).toBeInstanceOf(Uint8Array);
    expect(bytesEqual(got!, ALL_BYTES)).toBe(true);
  });

  test("embedded CRLF and NUL are preserved", async () => {
    await h.client.set("tricky", BYTES);
    expect(await h.client.get("tricky", raw)).toEqual(BYTES);
    expect(await h.client.getrange("tricky", 1, 2, raw)).toEqual(Buffer.from("\r\n"));
    expect(await h.client.mget("tricky", "absent", raw)).toEqual([BYTES, null]);
  });

  test("a payload larger than one TCP segment round-trips", async () => {
    await h.client.set("large", Buffer.from(LARGE));
    const got = await h.client.get("large", raw);
    expect(got!.length).toBe(LARGE.length);
    expect(bytesEqual(got!, LARGE)).toBe(true);
  });

  test("hash values written as buffers are stored as their bytes", async () => {
    expect(await h.client.hset("h", "f", BYTES)).toBe(1);
    expect(await h.client.hmset("h", ["g", BYTES])).toBe("OK");
    expect(await h.client.hget("h", "f", raw)).toEqual(BYTES);
    expect(await h.client.hmget("h", ["f", "absent"], raw)).toEqual([BYTES, null]);
    expect(await h.client.hgetall("h", raw)).toEqual({ f: BYTES, g: BYTES });
    expect(await h.client.hvals("h", raw)).toEqual([BYTES, BYTES]);
    expect(await h.client.hstrlen("h", "f")).toBe(BYTES.length);
  });

  test("list, set and sorted-set members keep their bytes", async () => {
    await h.client.rpush("l", BYTES, "a");
    expect(await h.client.lrange("l", 0, -1, raw)).toEqual([BYTES, Buffer.from("a")]);
    expect(await h.client.lpop("l", raw)).toEqual(BYTES);

    await h.client.sadd("s", BYTES);
    expect(await h.client.smembers("s", raw)).toEqual([BYTES]);
    expect(await h.client.sismember("s", BYTES)).toBe(true);

    await h.client.zadd("z", 1.5, BYTES);
    expect(await h.client.zrange("z", 0, -1, raw)).toEqual([BYTES]);
    expect(await h.client.zrange("z", 0, -1, "WITHSCORES", raw)).toEqual([[BYTES, 1.5]]);
    expect(await h.client.zscore("z", BYTES)).toBe(1.5);
  });

  test("stream fields, script values and send() replies keep their bytes", async () => {
    await h.client.set("k", BYTES);
    await h.client.xadd("x", "1-0", "f", BYTES);
    expect(await h.client.xrange("x", "-", "+", raw)).toEqual([[Buffer.from("1-0"), [Buffer.from("f"), BYTES]]]);
    expect(await h.client.eval("return ARGV[1]", 0, BYTES, raw)).toEqual(BYTES);
    expect(await h.client.eval("return redis.call('GET', KEYS[1])", 1, "k", raw)).toEqual(BYTES);
    expect(await h.client.send("GET", ["k"], raw)).toEqual(BYTES);
    expect(await h.client.send("LCS", ["k", "k"], raw)).toEqual(BYTES);
  });

  test("the option on a queued command holds for its result in the EXEC reply", async () => {
    await h.client.set("k", BYTES);
    await h.client.send("MULTI", []);
    await h.client.get("k", raw);
    await h.client.get("k");
    await h.client.strlen("k");
    const [bytes, text, length] = (await h.client.send("EXEC", [])) as [Buffer, string, number];
    expect(bytes).toEqual(BYTES);
    expect(typeof text).toBe("string");
    expect(length).toBe(BYTES.length);
  });

  test("keys with arbitrary bytes are listed and matched as bytes", async () => {
    await h.client.set(BYTES, "v");
    expect(await h.client.keys("*", raw)).toEqual([BYTES]);
    expect(await h.client.exists(BYTES)).toBe(true);
    expect(await h.client.send("RENAME", [BYTES, "plain"])).toBe("OK");
    expect(await h.client.get("plain")).toBe("v");
  });
});
