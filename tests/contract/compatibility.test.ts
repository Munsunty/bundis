import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { expect, test } from "bun:test";
import { RedisClient } from "bun";
import { embedServer, spawnServer } from "../../src";
import { commandNames } from "../../src/dispatcher";
import { arities } from "../../src/engine/arity";
import { mkTempDbPath, cleanupDb } from "../helpers/temp-db";
import { withServer } from "../helpers/server-harness";

test("Bun 1.4.5 command inventory has handlers and arity checks", () => {
  const skip = new Set(["constructor", "close", "connect", "duplicate", "send", "getBuffer"]);
  const names = Object.getOwnPropertyNames(RedisClient.prototype)
    .filter(
      (k) =>
        !skip.has(k) &&
        typeof Object.getOwnPropertyDescriptor(RedisClient.prototype, k)?.value === "function",
    )
    .map((k) => k.toUpperCase());
  const supported = commandNames();
  expect(supported.sort()).toEqual(Object.keys(arities).sort());
  if (Bun.version === "1.4.5") expect(names).toHaveLength(203);
  expect(names.filter((k) => !supported.includes(k))).toEqual([]);
});
test("SELECT isolates transactions, scans, caches, FLUSHDB and cross-database COPY", async () => {
  const s = embedServer({ dbPath: ":memory:", port: 0, databases: 16 });
  const a = new RedisClient(s.url),
    b = new RedisClient(s.url + "/1");
  try {
    await a.set("same", "a");
    await b.set("same", "b");
    expect(await a.get("same")).toBe("a");
    await a.send("WATCH", ["same"]);
    await b.set("same", "c");
    await a.send("MULTI", []);
    await a.get("same");
    expect(await a.send("EXEC", [])).toEqual(["a"]);
    expect(await a.send("COPY", ["same", "new", "DB", "1"])).toBe(1);
    expect(await b.get("new")).toBe("a");
    expect(await b.keys("*")).toEqual(["new", "same"]);
    await b.expire("same", 120);
    const info = await b.send("INFO", ["keyspace"]);
    expect(info).toContain("db0:keys=1,expires=0,");
    expect(info).toContain("db1:keys=2,expires=1,");
    expect(info).not.toContain("# Server");
    await b.flushdb();
    expect(await b.dbsize()).toBe(0);
    expect(await a.get("same")).toBe("a");
    await b.send("SELECT", ["0"]);
    expect(await b.get("same")).toBe("a");
    await a.flushall();
    expect(await a.dbsize()).toBe(0);
  } finally {
    a.close();
    b.close();
    s.stop();
  }
});
test("file-backed DBs preserve field deadlines, stream groups and Lua functions on clean shutdown during maintenance", async () => {
  const dbPath = mkTempDbPath();
  const options = { dbPath, port: 0, databases: 4 };
  const boot = () => {
    const s = embedServer(options);
    return { s, c: new RedisClient(s.url + "/2") };
  };
  let { s, c } = boot();
  try {
    const at = Date.now() + 120000;
    await c.send("MAINT", ["RUN"]);
    await c.hsetex("h", "PXAT", at, "FIELDS", 1, "a", "42");
    await c.xadd("work", "10-1", "k", "v");
    await c.xgroup("CREATE", "work", "g", "0");
    await c.xreadgroup("GROUP", "g", "user", "STREAMS", "work", ">");
    await c.function(
      "LOAD",
      "#!lua name=lib\nredis.register_function('read',function(keys,args) return redis.call('HGET',keys[1],args[1]) end)",
    );
    c.close();
    s.stop();
    expect(() => embedServer({ dbPath, port: 0 })).toThrow(/databases=4/);
    ({ s, c } = boot());
    expect(await c.send("HPEXPIRETIME", ["h", "FIELDS", "1", "a"])).toEqual([at]);
    expect(await c.fcall("read", 1, "h", "a")).toBe("42");
    expect(await c.xpending("work", "g")).toEqual([1, "10-1", "10-1", [["user", "1"]]]);
    await c.send("SELECT", ["0"]);
    expect(await c.dbsize()).toBe(0);
  } finally {
    c.close();
    s.stop();
    cleanupDb(dbPath);
  }
});
test.skipIf(process.platform === "win32")(
  "Unix socket launchers return an authenticated URL",
  async () => {
    for (const start of [embedServer, spawnServer]) {
      const unix = "/tmp/bundis-" + crypto.randomUUID() + ".sock";
      const server = await start({ dbPath: ":memory:", unix, password: "pw@/" });
      const c = new RedisClient(server.url, { autoReconnect: false });
      try {
        expect(await c.ping()).toBe("PONG");
        expect(server.port).toBe(0);
      } finally {
        c.close();
        await server.stop();
      }
    }
  },
);
test("INCREX keeps fixed windows and reports actual increments", () =>
  withServer(async ({ client: c }) => {
    const inc = (...args: string[]) => c.send("INCREX", ["key", ...args]);
    expect(await inc("BYINT", "5", "EX", "60")).toEqual([5, 5]);
    const expiry = await c.pexpiretime("key");
    expect(await inc("EX", "1", "ENX")).toEqual([6, 1]);
    expect(await c.pexpiretime("key")).toBe(expiry);
    expect(await inc("BYINT", "3", "UBOUND", "8")).toEqual([6, 0]);
    expect(await inc("BYINT", "3", "UBOUND", "8", "SATURATE")).toEqual([8, 2]);
    expect(await inc("BYFLOAT", "0.5", "PERSIST")).toEqual([8.5, 0.5]);
    expect(await c.ttl("key")).toBe(-1);
  }));
test("blocked pipeline resumes in order and disconnect releases a waiter", () =>
  withServer(async ({ client: c, makeClient, running }) => {
    const sub = await makeClient();
    const pending = Promise.all([sub.blpop("q", 1), sub.get("after")]);
    await Bun.sleep(20);
    await c.set("after", "ok");
    await c.rpush("q", "msg");
    expect(await pending).toEqual([["q", "msg"], "ok"]);
    const stopped = sub.blpop("other", 0).catch(() => {});
    await Bun.sleep(10);
    expect(running.server.waiters.size).toBe(1);
    sub.close();
    await stopped;
    await Bun.sleep(20);
    expect(running.server.waiters.size).toBe(0);
  }));

test("CLIENT LIST and UNBLOCK release the selected queue only", () =>
  withServer(async ({ client: c, makeClient, running }) => {
    const sub = await makeClient();
    const id = String(await sub.send("CLIENT", ["ID"]));
    expect(await c.send("CLIENT", ["LIST", "ID", id])).toContain("id=" + id + " ");
    const result = Promise.all([sub.blpop("jobs", 2), sub.ping()]);
    for (let n = 0; n < 100 && !running.server.waiters.size; n++) await Bun.sleep(2);
    expect(await c.send("CLIENT", ["UNBLOCK", id])).toBe(1);
    expect(await result).toEqual([null, "PONG"]);
    expect(await c.send("CLIENT", ["UNBLOCK", id])).toBe(0);
  }));

const openssl = Bun.which("openssl");
test.skipIf(!openssl)(
  "TLS with an ephemeral CA works for both launchers",
  async () => {
    const dir = mkdtempSync(join(tmpdir(), "bundis-tls-"));
    try {
      const tls = { certFile: join(dir, "localhost.crt"), keyFile: join(dir, "localhost.key") };
      const keys = Bun.spawnSync([
        openssl!,
        "req",
        "-x509",
        "-newkey",
        "rsa:2048",
        "-nodes",
        "-days",
        "1",
        "-subj",
        "/CN=localhost",
        "-addext",
        "subjectAltName=DNS:localhost,IP:127.0.0.1",
        "-keyout",
        tls.keyFile,
        "-out",
        tls.certFile,
      ]);
      expect(keys.exitCode).toBe(0);
      const ca = await Bun.file(tls.certFile).text();
      for (const start of [embedServer, spawnServer]) {
        for (const unix of process.platform === "win32"
          ? [undefined]
          : [undefined, "/tmp/bundis-" + crypto.randomUUID() + ".sock"]) {
          const server = await start({
            port: 0,
            dbPath: ":memory:",
            unix,
            tls,
            password: "pw@/",
            scripting: false,
          });
          const c = new RedisClient(server.url, {
            autoReconnect: false,
            tls: { ca, serverName: "localhost" },
          });
          try {
            expect(await c.ping()).toBe("PONG");
            await expect(c.eval("return 1", 0)).rejects.toThrow(/disabled/);
          } finally {
            c.close();
            await server.stop();
          }
        }
      }
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  },
  20000,
);
