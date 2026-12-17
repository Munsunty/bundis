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

check("string slices, BITFIELD overflow and bit offsets", async (r, { client: c }) => {
  await c.set("a", "abcdef");
  expect(await c.getrange("a", -3, -1)).toBe("def");
  expect(await c.setrange("a", 1, "bcD")).toBe(6);
  expect(await c.substr("a", 2, 3)).toBe("cD");
  await c.set("b", "acf");
  expect(await c.lcs("a", "b")).toBe("acf");
  expect(await c.setbit("bitmap", 9, 1)).toBe(0);
  expect(await c.getbit("bitmap", 9)).toBe(1);
  expect(await c.bitpos("bitmap", 1)).toBe(9);
  expect(await r("BITOP", "NOT", "neg", "bitmap")).toBe(2);
  expect(await c.bitcount("neg")).toBe(15);
  expect(
    await c.bitfield("c", "SET", "u8", 0, 255, "OVERFLOW", "FAIL", "INCRBY", "u8", 0, 1, "GET", "u8", 0),
  ).toEqual([0, null, 255]);
  expect(await c.bitfield("c", "INCRBY", "u8", 0, 1, "GET", "i8", "#0")).toEqual([0, 0]);
});
check("SORT BY/GET and STORE", async (r) => {
  await r("RPUSH", "list", "a", "b");
  await r("MSET", "n_a", 10, "n_b", 2);
  expect(await r("SORT", "list", "BY", "n_*", "GET", "#", "GET", "n_*")).toEqual(["b", "2", "a", "10"]);
  expect(await r("SORT", "list", "ALPHA", "DESC", "STORE", "list")).toBe(2);
  expect(await r("LRANGE", "list", 0, -1)).toEqual(["b", "a"]);
});
check("GEO scores, hashes and distances agree with Redis", async (r, { client: c }) => {
  expect(await c.geoadd("g", 13.361389, 38.115556, "Palermo", 15.087269, 37.502669, "Catania")).toBe(2);
  expect(await c.geohash("g", "Palermo", "Catania")).toEqual(["sqc8b49rny0", "sqdtr74hyu0"]);
  expect(await c.geodist("g", "Palermo", "Catania", "km")).toBe("166.2742");
  expect(
    await r(
      "GEOSEARCH",
      "g",
      "FROMMEMBER",
      "Palermo",
      "BYRADIUS",
      300,
      "km",
      "ASC",
      "WITHDIST",
      "WITHHASH",
    ),
  ).toEqual([
    ["Palermo", "0.0000", 3479099956230698],
    ["Catania", "166.2742", 3479447370796909],
  ]);
  expect(await r("GEOSEARCHSTORE", "box", "g", "FROMMEMBER", "Palermo", "BYBOX", 5, 5, "km")).toBe(1);
});
check("HyperLogLog union counts distinct values", async (r, { client: c }) => {
  await r("PFADD", "h", "a", "b", "c");
  expect(await c.pfadd("h", "b")).toBe(0);
  await r("PFADD", "j", "b", "d");
  expect(await c.pfcount("h", "j")).toBe(4);
  await c.pfmerge("h", "j");
  expect(await c.pfcount("h")).toBe(4);
  await r("PFADD", "many", ...Array.from({ length: 2000 }, (_, i) => String(i)));
  expect(Math.abs((await c.pfcount("many")) - 2000)).toBeLessThan(100);
});
check("stream commands, groups, pending entries and claims", async (r, { client: c }) => {
  expect(await c.xadd("x", "1-0", "f", "v")).toBe("1-0");
  expect(await c.type("x")).toBe("stream");
  await expect(c.get("x")).rejects.toThrow(/WRONGTYPE/);
  await expect(c.xadd("x", "1-0", "f", "v")).rejects.toThrow(/equal or smaller/);
  expect(await c.xadd("x", "1-*", "a", "b")).toBe("1-1");
  expect(await c.xlen("x")).toBe(2);
  expect(await c.xrange("x", "(1-0", "+")).toEqual([["1-1", ["a", "b"]]]);
  expect(await c.xrevrange("x", "+", "-", "COUNT", 1)).toEqual([["1-1", ["a", "b"]]]);
  await c.xgroup("CREATE", "x", "g", "0");
  expect(await c.xreadgroup("GROUP", "g", "alice", "COUNT", 1, "STREAMS", "x", ">")).toEqual({
    x: [["1-0", ["f", "v"]]],
  });
  expect(await c.xpending("x", "g")).toEqual([1, "1-0", "1-0", [["alice", "1"]]]);
  expect(await r("XCLAIM", "x", "g", "bob", 0, "1-0", "JUSTID")).toEqual(["1-0"]);
  expect(await r("XAUTOCLAIM", "x", "g", "carol", 0, "0", "JUSTID")).toEqual(["0-0", ["1-0"], []]);
  expect(await c.xack("x", "g", "1-0")).toBe(1);
  expect(await r("XTRIM", "x", "MAXLEN", 1)).toBe(1);
  expect(await c.xdel("x", "1-1")).toBe(1);
  expect(await r("XSETID", "x", "3-3")).toBe("OK");
  expect((await r("XINFO", "STREAM", "x"))["last-generated-id"]).toBe("3-3");
  expect(await c.xlen("x")).toBe(0);
});
check("XREAD BLOCK pins $ to the time the read began", async (r, h) => {
  const reader = await h.makeClient();
  const p = reader.xread("BLOCK", 1000, "STREAMS", "jobs", "$");
  await Bun.sleep(15);
  await r("XADD", "jobs", "42-0", "f", "work");
  expect(await p).toEqual({ jobs: [["42-0", ["f", "work"]]] });
  expect(await reader.xread("BLOCK", 10, "STREAMS", "jobs", "$")).toBeNull();
});
check("standalone metadata and WAIT", async (r, h) => {
  await h.makeClient();
  const info = await r("INFO");
  expect(info).toContain("tcp_port:" + h.port);
  expect(info).toContain("connected_clients:2");
  expect(await r("TIME")).toHaveLength(2);
  expect(await r("LASTSAVE")).toBeGreaterThan(0);
  expect(await r("WAIT", 1, 10)).toBe(0);
  expect(await r("DUMP", "x")).toBeNull();
  await expect(r("DEBUG", "OBJECT", "x")).rejects.toThrow(/not allowed/);
});
