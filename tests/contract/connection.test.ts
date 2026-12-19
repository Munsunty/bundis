import { expect, test } from "bun:test";
import { RedisClient } from "bun";
import { embedServer, type EmbeddedServer } from "../../src";
import { withServer } from "../helpers/server-harness";

/**
 * Connection lifecycle as the stock Bun 1.5 client sees it: what the server
 * still owes a client when it closes the connection, the reason `connect()`
 * gets when the handshake is refused, and what the client restores by itself
 * after a dropped connection (selected database, channel subscriptions).
 */

const until = async (ok: () => boolean | Promise<boolean>, ms = 5000): Promise<void> => {
  for (const end = Date.now() + ms; Date.now() < end; await Bun.sleep(5)) if (await ok()) return;
  throw new Error("condition not met in time");
};

/** Cut client sockets from the server side, as a network drop would. */
function dropClients(server: EmbeddedServer["server"]["server"], subscribersOnly = false): void {
  for (const conn of [...server.clients]) {
    if (!subscribersOnly || conn.inSubscribeMode()) conn.socket.terminate();
  }
}

/** Send raw RESP on a plain socket and collect everything until the server closes. */
async function exchange(port: number, wire: string): Promise<Buffer> {
  const chunks: Buffer[] = [];
  const closed = Promise.withResolvers<void>();
  const socket = await Bun.connect({
    hostname: "127.0.0.1",
    port,
    socket: {
      data: (_s, d) => void chunks.push(Buffer.from(d)),
      close: () => closed.resolve(),
      error: () => closed.resolve(),
    },
  });
  if (wire) socket.write(wire);
  await Promise.race([closed.promise, Bun.sleep(10_000)]);
  socket.end();
  return Buffer.concat(chunks);
}

const cmd = (...args: string[]) =>
  `*${args.length}\r\n` + args.map((a) => `$${Buffer.byteLength(a)}\r\n${a}\r\n`).join("");

test("QUIT behind a large reply delivers every byte before the close", () =>
  withServer(async ({ client, port }) => {
    const big = Buffer.alloc(8 * 1024 * 1024, 0x61);
    await client.set("big", big);
    const got = await exchange(port, cmd("GET", "big") + cmd("QUIT"));
    const head = `$${big.length}\r\n`;
    expect(got.length).toBe(head.length + big.length + 2 + 5);
    expect(got.subarray(0, head.length).toString()).toBe(head);
    expect(got.subarray(-7).toString()).toBe("\r\n+OK\r\n");
  }));

test("commands behind QUIT in the same pipeline do not run", () =>
  withServer(async ({ client, port }) => {
    const got = await exchange(port, cmd("SET", "a", "1") + cmd("QUIT") + cmd("SET", "b", "2"));
    expect(got.toString()).toBe("+OK\r\n+OK\r\n");
    expect(await client.exists("a")).toBe(true);
    expect(await client.exists("b")).toBe(false);
  }));

test("a client over maxclients gets the refusal before the close", async () => {
  const s = embedServer({ dbPath: ":memory:", port: 0, maxClients: 1 });
  const first = new RedisClient(s.url, { autoReconnect: false });
  try {
    await first.connect();
    expect((await exchange(s.port, "")).toString()).toBe("-ERR max number of clients reached\r\n");
    const second = new RedisClient(s.url, { autoReconnect: false });
    await expect(second.connect()).rejects.toThrow(/max number of clients reached/);
    second.close();
  } finally {
    first.close();
    s.stop();
  }
});

test("a wrong password rejects connect() with the server's reason", () =>
  withServer(
    async ({ port }) => {
      const bad = new RedisClient(`redis://:wrong@127.0.0.1:${port}`, { autoReconnect: false });
      const reason = await bad.connect().then(
        () => null,
        (e: Error & { code?: string }) => e,
      );
      bad.close();
      expect(reason?.code).toBe("ERR_REDIS_AUTHENTICATION_FAILED");
      expect(reason?.message).toStartWith("WRONGPASS");
    },
    { password: "s3cret" },
  ));

test("a database in the URL that the server lacks rejects connect() and writes nothing", () =>
  withServer(async ({ client, url }) => {
    const lost = new RedisClient(url + "/3", { autoReconnect: false });
    const reason = await lost.connect().then(
      () => null,
      (e: Error & { code?: string }) => e,
    );
    expect(reason?.code).toBe("ERR_REDIS_INVALID_COMMAND");
    expect(reason?.message).toBe("ERR DB index is out of range");
    await expect(lost.set("k", "v")).rejects.toThrow();
    lost.close();
    expect(await client.exists("k")).toBe(false);
  }));

test("after a dropped connection the client returns to the database it selected", async () => {
  const s = embedServer({ dbPath: ":memory:", port: 0, databases: 8 });
  const c = new RedisClient(s.url + "/1");
  const keysOf = async (db: number) => {
    const v = new RedisClient(s.url + "/" + db);
    try {
      return (await v.keys("*")).sort();
    } finally {
      v.close();
    }
  };
  const reconnected = async () => {
    dropClients(s.server.server);
    await until(() => s.server.server.clients.size === 0);
    await until(() => s.server.server.clients.size === 1);
  };
  try {
    await c.send("SELECT", ["5"]);
    await c.set("before", "x");
    await reconnected();
    await c.set("after", "y");
    expect(await keysOf(5)).toEqual(["after", "before"]);
    expect(await keysOf(1)).toEqual([]);

    // A SELECT that ran inside a transaction counts as well.
    await c.send("MULTI", []);
    await c.send("SELECT", ["6"]);
    await c.send("EXEC", []);
    await reconnected();
    await c.set("inside", "z");
    expect(await keysOf(6)).toEqual(["inside"]);
  } finally {
    c.close();
    s.stop();
  }
});

test("a subscriber is subscribed again after a dropped connection", () =>
  withServer(async ({ client, makeClient, running }) => {
    const sub = await makeClient();
    const got: string[] = [];
    await sub.subscribe("ch", (message: string) => void got.push(message));
    await client.publish("ch", "one");
    await until(() => got.length === 1);

    dropClients(running.server, true);
    await until(async () => {
      const [, count] = (await client.send("PUBSUB", ["NUMSUB", "ch"])) as [string, number];
      return count === 0;
    });
    await until(async () => {
      const [, count] = (await client.send("PUBSUB", ["NUMSUB", "ch"])) as [string, number];
      return count === 1;
    });
    expect(await client.publish("ch", "two")).toBe(1);
    await until(() => got.length === 2);
    expect(got).toEqual(["one", "two"]);
  }));

test("an error reply to a subscriber rejects that command", () =>
  withServer(async ({ makeClient }) => {
    const sub = await makeClient();
    await sub.subscribe("ch", () => {});
    expect(await sub.ping()).toBe("PONG");
    expect(await sub.send("PUBSUB", ["NUMSUB", "ch"])).toEqual(["ch", 1]);
    const reason = await sub.send("GET", ["k"]).then(
      () => null,
      (e: Error & { code?: string }) => e,
    );
    expect(reason?.code).toBe("ERR_REDIS_SERVER_ERROR");
    expect(reason?.message).toContain("only (P)SUBSCRIBE");
  }));

test("a reconnecting client outlasts a server at maxclients", async () => {
  const s = embedServer({ dbPath: ":memory:", port: 0, maxClients: 1 });
  const c = new RedisClient(s.url);
  let holder: { end(): unknown } | undefined;
  try {
    await c.set("k", "1");
    // The slot frees with the drop, and a plain socket takes it well before
    // the client's first retry.
    dropClients(s.server.server);
    holder = await Bun.connect({
      hostname: "127.0.0.1",
      port: s.port,
      socket: { data() {}, close() {}, error() {} },
    });
    await until(() => s.server.server.clients.size === 1);
    const queued = c.get("k");
    await Bun.sleep(300); // long enough for refused retries
    expect(c.connected).toBe(false);
    holder.end();
    expect(await queued).toBe("1");
  } finally {
    holder?.end();
    c.close();
    s.stop();
  }
});

test("commands queued while the server is down run after it restarts on the same port", async () => {
  let s = embedServer({ dbPath: ":memory:", port: 0 });
  const port = s.port;
  const c = new RedisClient(s.url);
  try {
    await c.set("a", "1");
    s.stop();
    await until(() => !c.connected);
    const queued = c.set("b", "2");
    s = embedServer({ dbPath: ":memory:", port });
    expect(await queued).toBe("OK");
    expect(await c.get("b")).toBe("2");
  } finally {
    c.close();
    s.stop();
  }
});
