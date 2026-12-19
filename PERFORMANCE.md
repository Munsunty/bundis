# bundis benchmarks

**English** · [한국어](./PERFORMANCE.ko.md) · [README](./README.md) · [Raw results](./bench/results.json)

**Which mode should I use?** In this run, embedded GET and SET took about as long as their separate-process equivalents when issued one at a time. At 100 requests in flight, the separate process handled more writes. Start with `embedServer()` for a small application. If synchronous database work delays your request handlers, measure `spawnServer()` with the same application load.

## Test conditions

- **17 December 2026** · Bun 1.4.5 · Apple M5, 10 cores · 24 GiB · macOS 27.0.1 (Darwin 27.0.0). Not yet re-measured for bundis 0.6.5 on Bun 1.5.0.
- The full run completed 31 cases in 124 seconds. It used the development tree based on `2ec7368` with local changes. The manifest still read `0.5.1`. These results apply to the tested source tree, which includes the expanded command set.
- The standard `Bun.RedisClient` connected over loopback TCP with automatic reconnection disabled. File-backed SQLite used WAL, `synchronous=NORMAL`, a 64 MiB hot cache and automatic worker maintenance unless a case changed a setting.
- All cases except the embedded measurements in G1 and G2 used `spawnServer()`. Only E1 used `:memory:` for comparison. Application traffic, remote networks, TLS and a separate Redis server were outside the benchmark.

## Embedded and separate processes · G1

One client, 100,000 preloaded keys, 64-byte values. GET reads existing keys. SET overwrites them. Each throughput run warmed up with 10,000 operations and timed 100,000 more at a sliding window of 100 outstanding requests.

| Mode | Command | Run 1 | Run 2 | Run 3 | Median (ops/s) |
|---|---:|---:|---:|---:|---:|
| `embedServer()` | GET | 318,817 | 315,615 | 361,917 | **318,817** |
| `embedServer()` | SET | 89,107 | 93,744 | 98,762 | **93,744** |
| `spawnServer()` | GET | 351,398 | 308,637 | 350,070 | **350,070** |
| `spawnServer()` | SET | 134,315 | 126,862 | 133,187 | **133,187** |

Times below are client-observed round trips in microseconds with a single request in flight. Each row used 10,000 warm-up requests followed by 20,000 measured requests. These percentiles describe sequential use. With a full pipeline, queueing adds latency.

| Mode | Command | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| `embedServer()` | GET | 18.5 | 30.3 | 102.5 |
| `embedServer()` | SET | 32.8 | 40 | 67.5 |
| `spawnServer()` | GET | 18.8 | 25.8 | 54.3 |
| `spawnServer()` | SET | 32.5 | 41.1 | 87.2 |

The embedded client and server share an event loop. The separate process can use another CPU core. The two configurations include different scheduling costs, even with the same TCP transport.

## Embedded command costs · G2

Each row measures 2,000 sequential calls after 500 warm-up calls. The test validates both counters, the stored hash value and the final stream lengths. Times are in microseconds.

| Command | p50 | p95 | p99 |
|---|---:|---:|---:|
| `INCR` | 33.7 | 42.5 | 74 |
| `EVALSHA` | 78.5 | 131.1 | 445 |
| `HSETEX` | 40.5 | 51.4 | 144 |
| `XADD MAXLEN = 100` | 64.5 | 128.3 | 397.9 |
| `XADD MAXLEN = 1000` | 227.9 | 535.9 | 1,218.5 |

- `EVALSHA` runs a loaded script that calls `INCR` once. Use the direct command when a script would only perform that single operation.
- `HSETEX` writes a 64-byte field and refreshes a 60-second expiry.
- Both streams were prefilled to their limit. Every `XADD` adds one 64-byte field and trims to the exact length. With 1,000 entries, median append time was **3.53×** the 100-entry result. The implementation rewrites the stream and its group state on each change. Choose a retention limit appropriate for your queue.

## Cache and data size

| Cache | GET ops/s | SET ops/s | GET p50 (µs) | GET p99 (µs) |
|---|---:|---:|---:|---:|
| 64 MiB | 396,084 | 146,139 | 17.8 | 53.8 |
| Off | 207,925 | 164,164 | 26 | 65.3 |

On the same 100,000-key workload (I1), the cache delivered **1.90×** the GET throughput. SET throughput was lower with the cache enabled. Test both settings if most of your traffic is writes. These are independent runs from G1.

| Value size | In flight | GET MB/s | SET MB/s |
|---|---:|---:|---:|
| 1 KiB | 100 | 379 | 85 |
| 16 KiB | 32 | 3,527 | 437 |
| 256 KiB | 8 | 715 | 445 |

C1 uses 1,000 keys and reports decimal MB/s for the value bytes alone. The 256 KiB working set exceeds the cache. Each size was measured once. Small transfers and large sequential transfers put different pressure on the client, cache and storage.

## Startup, batching and subscribers

| Case | Measurement | Result |
|---|---:|---:|
| E3 | Process start to first GET reply | 20.2 ms |
| F1 | Pipelined SET | 288,469 keys/s |
| F1 | Sequential SET | 34,808 keys/s |
| F1 | MULTI/EXEC (100 SET) | 245,851 keys/s |
| F1 | MSET (100 keys/call) | 339,252 keys/s |
| F2 | PUBLISH to 1 subscriber | 249,657 deliveries/s |
| F2 | PUBLISH to 10 subscribers | 392,447 deliveries/s |
| F2 | PUBLISH to 50 subscribers | 388,083 deliveries/s |

E3 measures five process starts with fresh copies of a 100,000-key file. It checks the first GET result. The reported total is the median of each start's elapsed time through the first reply. The OS may still cache file pages. F1 counts individual key writes. F2 counts messages received across all subscriber connections, which share one client process.

## Latency with expiring keys · F3

The client scheduled 5,000 GETs/s for five seconds per run on 20,000 preloaded keys. In the expiration runs another 50,000 keys expired across a four-second window or at a single deadline. The clock starts at the scheduled send time, so it includes client scheduling delays as well as server and network time.

| Expiration | p50 (ms) | p95 (ms) | p99 (ms) | GET ops/s |
|---|---:|---:|---:|---:|
| None | 0.679 | 1.198 | 2.266 | 4,999 |
| Staggered | 0.662 | 1.179 | 2.287 | 5,000 |
| Simultaneous | 0.669 | 1.189 | 2.197 | 4,999 |

These runs lasted five seconds each and did not verify when physical reclamation completed. They cannot establish a long-running tail-latency guarantee.

## Interpreting variation

B2 measured GET after an insert workload on the same server. Its repeats were 33,037, 401,266 and 375,698 ops/s. The first run was much slower. The README uses G1 for **both** launch modes, with a fresh database per mode and the same operation order. All cases, including the outlier, are retained in the JSON.

The [earlier report](https://github.com/Munsunty/bundis/blob/2ec7368b93e7e537ae0628a3f412018f21e487ef/PERFORMANCE.md) used Bun 1.3.14, different maintenance behavior and a different test harness. To measure a release-to-release change, rerun both revisions with the same Bun version, settings and machine.

## Reproduce

Run these commands from a source checkout. Allow loopback connections and write access to the temporary directory.

```sh
bun install
bun --no-env-file bench/run.ts
bun --no-env-file bench/run.ts --only G1,G2
bun --no-env-file bench/run.ts --quick --only G1
```

A successful full run writes `bench/results.json`. A filtered, quick or failed run writes `bench/results.local.json`. A failed group or an empty selection returns a nonzero exit code. Use the raw per-run samples to check variation before updating the README.
