# bundis

**English** · [한국어](./README.ko.md) · [Benchmarks](./PERFORMANCE.md) · [MIT](./LICENSE)

Run a Redis-compatible server **inside a Bun application**. Connect with the standard [`Bun.RedisClient`](https://bun.com/docs/runtime/redis) and store data in SQLite. One application can own its cache, sessions, counters, queues and Pub/Sub channels without installing Redis or running a container.

Designed for **one server per database file**. Requires **Bun 1.5.0** or later. Tested with Bun 1.5.0 over RESP3.

[Quick start](#quick-start) · [Performance](#performance) · [Compatibility](#compatibility) · [Configuration](#configuration) · [Operations](#operations) · [Testing](#testing)

## Quick start

```sh
bun add bundis
```

This guide covers bundis **0.6.5**. If you installed an earlier version, check its command and configuration support before using the examples below.

```ts
import { RedisClient } from "bun";
import { embedServer } from "bundis";

const server = embedServer({ port: 0, dbPath: "./data.db" });
const client = new RedisClient(server.url);

try {
  await client.set("session:42", "alice", "EX", 3600);
  console.log(await client.get("session:42")); // "alice"
  console.log(await client.incr("visits"));    // 1 on a new database
} finally {
  client.close();
  server.stop();
}
```

`port: 0` lets the OS choose a free port. Use `dbPath: ":memory:"` for isolated tests. In a long-running app, create one server on startup, reuse the client and run the cleanup on shutdown.

### Choose where the server runs

| Mode | When to use it | Shutdown |
|---|---|---|
| `embedServer()` | Tests, local development and single-process applications. SQLite calls share the app's event loop. | `server.stop()` |
| `await spawnServer()` | A separate Bun process keeps synchronous database work off the app's event loop. | `await server.stop()` |
| `bunx bundis` | Multiple Bun clients need one independently managed endpoint. | SIGINT or SIGTERM |

```ts
import { RedisClient } from "bun";
import { spawnServer } from "bundis";

const server = await spawnServer({ port: 0, dbPath: "./jobs.db" });
const client = new RedisClient(server.url);

try {
  await client.rpush("jobs", "send-receipt");
  console.log(await client.lpop("jobs"));
} finally {
  client.close();
  await server.stop();
}
```

```sh
bunx bundis --host 127.0.0.1 --port 6379 --db ./data.db
```

The CLI writes one JSON readiness event (`bundis:ready`) to stdout and logs to stderr. Connect to `redis://127.0.0.1:6379` for the example above.

## Performance

Measured on 17 December 2026 with Bun 1.4.5 on an Apple M5 (10 cores, 24 GiB). Both modes ran the development source over loopback TCP with file-backed SQLite WAL and a 64 MiB hot cache. These numbers have not been re-measured for bundis 0.6.5 on Bun 1.5.0.

| Mode | GET hits/s | SET overwrites/s | Single GET p50 / p99 | Single SET p50 / p99 |
|---|---:|---:|---:|---:|
| `embedServer()` | 318,817 | 93,744 | 18.5 / 102.5 µs | 32.8 / 67.5 µs |
| `spawnServer()` | 350,070 | 133,187 | 18.8 / 54.3 µs | 32.5 / 87.2 µs |

G1 used 100,000 keys and 64-byte values. Throughput is the median of three 100,000-operation runs with up to 100 requests in flight. Single-request times come from a separate run of 20,000 sequential requests per command. In embedded mode the app and server share an event loop, so application load matters.

Additional measurements with `spawnServer()`

| Workload | Result |
|---|---:|
| GET, 16 KiB values, 32 requests in flight | 3,527 MB/s |
| MSET, 100 keys per call | 339,252 keys/s |
| Pub/Sub, 50 subscribers combined | 388,083 deliveries/s |
| Process start through first GET, 100,000 keys, median of 5 starts | 20.2 ms |

[Full results and methodology](./PERFORMANCE.md) · [Raw measurements](./bench/results.json)

## Compatibility

The [inventory test](https://github.com/Munsunty/bundis/blob/main/tests/contract/compatibility.test.ts) checks that all **204 command methods** on Bun 1.5.0 have a [server handler](./src/dispatcher.ts) and [argument count checks](./src/engine/arity.ts). The server recognizes **217 commands** in total. `getBuffer()` uses `GET`. Connection helpers and `send()` have no separate wire command. Coverage counts command names. Individual options, errors and return values can differ from Redis.

| Area | Examples |
|---|---|
| Strings and keys | Conditional `SET`, `GETEX`, `MGET`, `MSET`, counters, `SCAN`, `COPY`, `RENAME`, `DUMP`, `RESTORE`, TTLs |
| Hashes | `HSCAN`, `HSETEX`, `HGETEX`, `HGETDEL`, field expiration and persistence |
| Lists, sets and sorted sets | Blocking pops and moves, unions, intersections, rank, score and lexicographic ranges, `SORT` |
| Streams | `XADD`, `XREADGROUP`, pending entries, acknowledgements, claims and trimming |
| Messaging and transactions | Channel, pattern and shard Pub/Sub, `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| Binary and analytics | `{ buffer: true }` replies, bitmaps, `BITFIELD`, `LCS`, GEO search, HyperLogLog |
| Lua | `EVAL`, `EVALSHA`, `SCRIPT`, `FUNCTION`, `FCALL` |
| Server | `HELLO`, `AUTH`, `SELECT`, `INFO`, `CLIENT`, `COMMAND`, `CONFIG`, `MAINT` |

`await client.increx("hits", "EX", 60, "ENX")` increments a counter and sets a 60-second expiry only if it has no expiry yet. Use `send()` for commands without a dedicated method, such as `RESTORE`. Pass `{ buffer: true }` as the last argument to read stored bytes as a `Buffer`, for example `await client.hget("images", "logo", { buffer: true })`.

After a dropped connection, the client returns to the database it selected and subscribes to its channels again. It does not restore pattern subscriptions. Use separate connections for subscriptions, blocking reads and independent transactions. Blocked connections queue later commands in order, up to 8 MiB. The maximum finite blocking timeout is 2,147,483,647 ms.

### Limits to check before migrating

- **Single instance.** No replication, Cluster, Sentinel, automatic failover or per-user ACLs. `WAIT` has zero replicas. `DEBUG` is disabled. `OBJECT` and `LASTSAVE` are approximations. Administrative commands support a subset of Redis options. Only `maint-*` settings change via `CONFIG SET`. Other settings can return `OK` without taking effect.
- **Trusted scripts.** The JavaScript dependency `fengari-web` loads on demand. Each invocation uses a restricted Lua 5.3 state with `redis.call`, `redis.pcall`, `KEYS`, `ARGV` and basic `cjson`. Redis Lua 5.1 libraries, numeric behavior and flags can differ. A 1 MiB text limit and roughly 500,000 instructions per invocation do not isolate memory or limit time inside commands. Set `scripting: false` if clients are untrusted. The volatile cache holds up to 1,024 scripts. Stored functions persist in file databases.
- **Large collections.** Each stream and its consumer groups share one SQLite blob, rewritten on mutation. Bound the length with `MAXLEN` or `XTRIM`. Some list edits, member scans, set operations and geo queries load the entire collection. Keyspace `SCAN` retains up to 4,096 cursor tokens per server.
- **Data exchange.** `DUMP` emits binary Redis payloads, which `client.dump()` returns as a `Buffer`. `RESTORE` reads payloads written by bundis, with `REPLACE` and `ABSTTL`. It accepts `IDLETIME` and `FREQ` and ignores them. It refuses Redis's compact encodings (listpack, intset, quicklist, compressed or integer-encoded strings) with `ERR Bad data format`, so most dumps taken from Redis do not load. Back up SQLite separately.

## Configuration

Pass options directly to `embedServer` and `spawnServer`. Both read `REDIS_PASSWORD` when `password` is omitted. The other environment variables apply to the CLI, where flags take precedence.

| Option | CLI flag | Environment | Default | Purpose |
|---|---|---|---|---|
| `host` | `--host` | `REDIS_HOST` | `127.0.0.1` | Bind address. |
| `port` | `--port` | `REDIS_PORT` | `6379` | TCP port. `0` picks a free one. |
| `dbPath` | `--db` | `REDIS_DB_PATH` | `./data.db` | SQLite file or `:memory:`. |
| `unix` | `--unix` | `BUNDIS_UNIX` | — | Absolute socket path. Disables TCP. |
| `tls` | `--tls-cert`, `--tls-key` | `BUNDIS_TLS_CERT`, `BUNDIS_TLS_KEY` | — | PEM paths `{ certFile, keyFile }` for TCP or Unix sockets. |
| `password` | `--password` | `REDIS_PASSWORD` | — | Shared password for `AUTH`. |
| `databases` | `--databases` | `BUNDIS_DATABASES` | `1` | Logical databases, 1–1,024. |
| `scripting` | `--scripting` | `BUNDIS_SCRIPTING` | `true` | Lua. CLI values are `on` and `off`. |
| `maxMemoryMb` | `--max-memory-mb` | `REDIS_MAX_MEMORY_MB` | `256` | Budget in MiB. SQLite page cache uses 50%. |
| `cacheMb` | `--cache-mb` | `REDIS_CACHE_MB` | `maxMemoryMb / 4` | Hot cache in MiB. `0` disables it. |
| `cacheIdleSec` | `--cache-idle` | `REDIS_CACHE_IDLE_SEC` | `300` | Base idle time in seconds. |
| `reaperIntervalMs` | `--reaper` | `REDIS_REAPER_MS` | `100` | Expiry sweep interval in ms. |
| `maxClients` | `--max-clients` | `REDIS_MAX_CLIENTS` | `10000` | Concurrent connection limit. |
| `maintenance` | `--maintenance` | `REDIS_MAINTENANCE` | `auto` | `auto` enables the worker for files. `worker` requires a file. `off` disables it. |
| `maint` | `--maint-<name> <value>` | — | — | Initial worker settings. See Operations. |

### Connections and logical databases

The default endpoint listens on loopback. Restrict network and socket access. Configure TLS and a password for network connections. The returned `server.url` includes any password, so keep it out of logs. For a private certificate authority, supply the CA to the client's `tls` option.

Existing files keep their single-DB key layout. Enable multiple logical databases on an **empty file** and reopen it with the same count. With `databases: 16`, use `new RedisClient(server.url + "/2")` on TCP or `await client.send("SELECT", ["2"])`. `FLUSHDB` clears the selected database and `FLUSHALL` clears every database. Channels and stored functions are shared. If the URL names a database that the server does not have, `connect()` rejects with `ERR DB index is out of range`.

## Operations

### Persistence and maintenance

SQLite uses WAL and `synchronous=NORMAL`. Only one server can write each file. File databases use a maintenance worker by default. It reclaims expired and deleted rows, checkpoints the WAL and can return free pages to disk. A lock file (`<db>.lock`) protects worker-mode databases against a second server.

**During maintenance, acknowledged writes can still be in memory.** Reads include those writes. A clean shutdown applies them to SQLite. A process crash before the flush can lose them. Set `maintenance: "off"` to write directly to SQLite and accept synchronous cleanup on the event loop. Keep backups of important data.

The write-through hot cache accelerates string reads. It starts empty on restart, evicts entries by recency and adjusts idle lifetimes by access frequency. Check `INFO Cache` for entries, hits and evictions. The memory budget sizes caches and buffers. Total process memory may exceed that budget.

```ts
await client.send("CONFIG", ["SET", "maint-flush-budget-ms", "2"]);
await client.send("MAINT", ["RUN"]);
console.log(await client.send("MAINT", ["STATUS"]));
```

<details>
<summary>Worker settings and troubleshooting</summary>

| Parameter | Default | Purpose |
|---|---|---|
| `maint-enabled` | `yes` | Run cycles automatically. `MAINT RUN` also works when disabled. |
| `maint-interval-sec` | `60` | Periodic interval in seconds. `0` disables it. |
| `maint-expired-threshold` | `10000` | Start at this many expired or deleted keys. `0` disables it. |
| `maint-max-run-ms` | `5000` | Time budget per worker cycle. |
| `maint-chunk-rows` | `2000` | Rows deleted per transaction. |
| `maint-buffer-max-mb` | `64` | Request an early stop at this buffer size in MiB. |
| `maint-flush-budget-ms` | `5` | Time budget per write-buffer flush step. |
| `maint-vacuum-step-pages` | `256` | Pages per incremental vacuum. `0` disables reclaim. |
| `maint-maxkeys` | `0` | Key count threshold. `0` disables it. |
| `maint-maxdisk-mb` | `0` | Disk threshold in MiB. `0` disables it. |
| `maint-eviction-policy` | `noeviction` | `volatile-ttl` evicts keys nearest expiry when over a threshold. |
| `maint-evict-batch` | `1000` | Maximum evictions per cycle. |

- File space reclamation needs `auto_vacuum=INCREMENTAL`. New worker-mode files use it automatically. Check `disk_auto_vacuum` in `INFO` before planning an offline `VACUUM` for an older file.
- Deleting a collection marks it as expired. Reusing that key before cleanup may remove the old rows synchronously. `FLUSHALL` scales with the number of keys.
- If the worker fails to start, `INFO` reports `maint_worker:failed` and the reason. Writes continue directly to SQLite.

</details>

### Bundling

Bundis ships TypeScript source. Embedded maintenance works in minified `bun build` output. `spawnServer` needs its CLI on disk. In a bundle, set `cliPath: "node_modules/bundis/src/cli.ts"` to point to an installed copy. `bunPath` and `readyTimeoutMs` select the Bun executable and the startup timeout (default 10 seconds).

## Testing

From a repository checkout, install dependencies and run the local checks. The test suite uses temporary databases and real Bun clients.

```sh
bun install
REDIS_URL='' BUNDIS_TEST_REDIS_URL='' bun --no-env-file test
REDIS_URL='' BUNDIS_TEST_REDIS_URL='' bun --no-env-file run test:worker
bun run typecheck
bun run lint
```

`bun run check` runs the same type checks with Bun's built-in checker. The optional differential suite uses a disposable Redis 8.2 instance. It writes prefixed keys, runs Lua, publishes a message, restores binary dumps and removes its keys. `REDIS_URL` is a fallback when `BUNDIS_TEST_REDIS_URL` is unset.

```sh
BUNDIS_TEST_REDIS_URL=redis://127.0.0.1:6379 BUNDIS_TEST_REDIS8=1 \
  bun --no-env-file test tests/contract/differential.test.ts
```

The Redis 8.2.3 comparison covers 190 successful requests, 11 rejected requests and eight checks on restored data. The TLS test generates a temporary certificate when OpenSSL is available.

## License

[MIT](./LICENSE) © Munsunty
