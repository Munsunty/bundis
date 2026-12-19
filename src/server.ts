/**
 * L1 Transport — Bun.listen TCP server and socket lifecycle.
 *
 * Per connection (§4.1): accumulate bytes in the parser, drain complete commands
 * in arrival order, dispatch each serially (handlers are synchronous over
 * bun:sqlite), and write replies in order. Connection state lives on
 * `socket.data`. Backpressure is handled via the `drain` callback.
 */

import { database } from "./storage/databases";
import type { Socket, TCPSocketListener, UnixSocketListener, SocketHandler } from "bun";
import { Waiters } from "./sidecar/waiters";
import { Connection } from "./connection";
import { dispatch } from "./dispatcher";
import { ProtocolError } from "./resp/parser";
import { R } from "./resp/types";
import { SqliteStorage } from "./storage/sqlite";
import { HotCacheStorage } from "./storage/cache";
import { OverlayStorage } from "./storage/overlay";
import type { StorageEngine } from "./storage/types";
import { PubSubHub } from "./sidecar/pubsub";
import { releaseSnapshot, WatchRegistry } from "./sidecar/watch";
import { MemoryGuard } from "./sidecar/memory-guard";
import { ExpiryReaper } from "./sidecar/reaper";
import { Maintenance } from "./sidecar/maintenance";
import { acquireDbLock, assertDbUnlocked } from "./sidecar/lockfile";
import type { ServerConfig } from "./config";
import type { ServerContext } from "./engine/context";

import { writes as WRITE_COMMANDS } from "./engine/arity";

export interface RunningServer {
  /** Actual bound port (resolves `port: 0` used by tests). */
  readonly port: number;
  readonly hostname: string;
  readonly server: ServerContext;
  /** Stop accepting connections, stop the reaper, and close storage. */
  stop(): void;
}

export function startServer(config: ServerConfig): RunningServer {
  const count = config.databases ?? 1;
  if (!Number.isInteger(count) || count < 1 || count > 1024)
    throw new Error("databases must be an integer between 1 and 1024");
  if (config.unix && !config.unix.startsWith("/")) throw new Error("Unix socket path must be absolute");
  const tls = config.tls
    ? { cert: Bun.file(config.tls.certFile), key: Bun.file(config.tls.keyFile) }
    : undefined;
  const watch = new WatchRegistry();
  const clients = new Set<Connection>();
  const waiters = new Waiters((c, cmd) => {
    if (!clients.has(c)) return;
    const now = Date.now();
    expireFields(now);
    dispatch(c, cmd, ctx, now);
  });
  const fileDb = config.dbPath !== ":memory:" && config.dbPath !== "";
  const mode = config.maintenance ?? "auto";
  if (mode === "worker" && !fileDb) {
    // The worker needs its own connection to the same file; an in-memory
    // database is private to one connection. ("auto" falls back silently.)
    console.error("bundis: --maintenance worker needs a file database; maintenance disabled");
  }
  const workerMode = mode !== "off" && fileDb;
  // Single-writer contract: worker mode cannot use EXCLUSIVE locking (it needs
  // a second connection), so it holds a lock file; exclusive mode refuses to
  // open a file that a live worker-mode server holds.
  let releaseLock: (() => void) | null = null;
  if (workerMode) releaseLock = acquireDbLock(config.dbPath);
  else if (fileDb) assertDbUnlocked(config.dbPath);

  let cache: HotCacheStorage | null = null;
  let overlay: OverlayStorage | null = null;
  let maintenance: Maintenance | null = null;
  let sqlite: SqliteStorage;
  try {
    sqlite = new SqliteStorage(config.dbPath, {
      databases: count,
      onWrite: (key) => {
        // Applying the IDLE buffer only converges SQLite to the merged view
        // that WATCH versions and the hot cache already reflect (both were
        // updated when the buffered write happened). Re-bumping would abort
        // innocent EXECs; re-invalidating would evict every key written
        // during maintenance from the write-through cache.
        if (overlay?.applying) return;
        watch.bump(key);
        waiters.notify(key);
        cache?.invalidate(key); // every mutation evicts its stale cache entry
      },
      onFlushAll: () => {
        if (overlay?.applying) return;
        watch.bumpAll();
        cache?.invalidateAll();
      },
      // 50% of the overall memory budget goes to the SQLite page cache.
      pageCacheKb: Math.floor(config.maxMemoryBytes / 2 / 1024),
      exclusive: !workerMode,
      lazyDelete: workerMode,
      incrementalVacuum: workerMode,
    });
    if (workerMode) {
      overlay = new OverlayStorage(
        sqlite,
        {
          onWrite: (key) => {
            watch.bump(key);
            waiters.notify(key);
            cache?.invalidate(key);
          },
          onFlushAll: () => {
            watch.bumpAll();
            cache?.invalidateAll();
          },
          onPressure: () => maintenance?.onPressure(),
        },
        // The worker owns physical deletion; the main thread never sweeps.
        { mainThreadSweep: false },
      );
      maintenance = new Maintenance(sqlite, overlay, config.maintParams ?? {});
      // Runtime enforcement of the IDLE invariant: while the overlay buffers
      // (and is not applying its buffer), no write statement may reach SQLite.
      const ov = overlay;
      sqlite.setWriteGuard(() => ov.active && !ov.applying);
    }
  } catch (err) {
    releaseLock?.();
    throw err;
  }
  const engine: StorageEngine = overlay ?? sqlite;
  const storage: StorageEngine =
    config.cacheMaxBytes > 0
      ? (cache = new HotCacheStorage(engine, {
          maxBytes: config.cacheMaxBytes,
          baseIdleMs: config.cacheIdleMs,
        }))
      : engine;
  const hub = new PubSubHub();
  const databases =
    count === 1 ? [storage] : Array.from({ length: count }, (_, i) => database(storage, i));
  const ctx: ServerContext = {
    databases,
    storage,
    hub,
    watch,
    config,
    maintenance,
    clients,
    waiters,
    trackIdle: false,
    access: new Map(),
    started: Date.now(),
    get port(): number {
      return "port" in listener ? (listener.port ?? 0) : 0;
    },
    nextFieldExpiry: storage.nextDeadline(),
  };
  function expireFields(now: number) {
    if (ctx.nextFieldExpiry > now) return;
    storage.withTransaction(() => {
      for (const { key, field } of storage.deadlines(now)) {
        if (storage.typeOf(key, now) === "hash") storage.hDel(key, [field], now);
      }
    });
    ctx.nextFieldExpiry = storage.nextDeadline();
  }

  const reaper = new ExpiryReaper(storage, config.reaperIntervalMs, expireFields);
  reaper.start();
  maintenance?.start();

  // Aggregate buffer ceiling across all connections (inbound parser + outbound
  // backpressure), independent of per-connection caps.
  const guard = new MemoryGuard(config.maxMemoryBytes);

  const socket: SocketHandler<Connection> = {
    open(socket: Socket<Connection>) {
      if (clients.size >= config.maxClients) {
        socket.end("-ERR max number of clients reached\r\n");
        return; // socket.data stays unset; close() skips it
      }
      // Nagle interacts badly with small request/reply round-trips.
      (socket as unknown as { setNoDelay?: (on: boolean) => void }).setNoDelay?.(true);
      socket.data = new Connection(socket, guard);
      clients.add(socket.data);
    },
    data(socket: Socket<Connection>, chunk: Buffer) {
      const conn = socket.data;
      // Cork: coalesce every reply from this batch into one socket.write.
      conn.cork();
      let fatal = false;
      try {
        const before = conn.parser.bufferedBytes;
        conn.parser.push(new Uint8Array(chunk.buffer, chunk.byteOffset, chunk.byteLength));
        const commands = conn.parser.drain();
        // Account the net change in the inbound buffer against the global cap.
        guard.add(conn.parser.bufferedBytes - before);
        if (guard.overLimit) throw new ProtocolError("server memory limit reached");
        const now = Date.now();
        expireFields(now);
        let writes = 0;
        for (const c of commands) if (WRITE_COMMANDS.has(c.name)) writes++;
        if (writes > 1) {
          // Group commit: one WAL commit for the whole pipelined batch.
          // dispatch() never throws (errors become RESP replies), so the
          // transaction always commits; replies flush after (uncork below).
          // (Through the overlay: while it buffers, nothing hits SQLite.)
          engine.withTransaction(() => {
            for (const command of commands) dispatch(conn, command, ctx, now);
          });
        } else {
          for (const command of commands) dispatch(conn, command, ctx, now);
        }
      } catch (err) {
        if (err instanceof ProtocolError) {
          conn.send(R.error("ERR", `Protocol error: ${err.message}`));
        } else {
          // Contain the blast radius to this connection — one bad socket
          // must never take down the whole server.
          console.error(`bundis: connection #${conn.id} error:`, err);
          conn.send(R.error("ERR", "internal error"));
        }
        guard.sub(conn.parser.bufferedBytes); // releasing this connection's inbound bytes
        fatal = true;
      } finally {
        // Replies leave in arrival order; a fatal error closes behind its reply.
        if (fatal) conn.end();
        else conn.uncork();
      }
    },
    drain(socket: Socket<Connection>) {
      socket.data?.flush();
    },
    close(socket: Socket<Connection>) {
      const conn = socket.data;
      if (conn) {
        clients.delete(conn);
        waiters.drop(conn);
        guard.sub(conn.parser.bufferedBytes); // release inbound bytes (markClosed releases outbound)
        conn.markClosed();
        hub.drop(conn);
        if (conn.watch) {
          releaseSnapshot(watch, conn.watch); // refcounted registry interest
          conn.watch = null;
        }
      }
    },
    error(socket: Socket<Connection>) {
      socket.data?.markClosed();
    },
  };
  let listener: TCPSocketListener<Connection> | UnixSocketListener<Connection>;
  try {
    listener = config.unix
      ? Bun.listen<Connection>({ unix: config.unix, tls, socket })
      : Bun.listen<Connection>({ hostname: config.host, port: config.port, tls, socket });
  } catch (error) {
    reaper.stop();
    maintenance?.shutdown();
    storage.close();
    releaseLock?.();
    throw error;
  }
  let stopped = false;
  return {
    port: "port" in listener ? (listener.port ?? 0) : 0,
    hostname: "hostname" in listener ? (listener.hostname ?? config.host) : config.host,
    server: ctx,
    stop() {
      if (stopped) return;
      stopped = true;
      waiters.close();
      reaper.stop();
      listener.stop(true);
      // Drains the IDLE write buffer into SQLite before the file closes.
      maintenance?.shutdown();
      storage.close();
      releaseLock?.();
    },
  };
}
