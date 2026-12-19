# bundis

[English](./README.md) · **한국어** · [성능 측정 결과](./PERFORMANCE.ko.md) · [MIT](./LICENSE)

**Bun 앱 안에서 Redis 호환 서버를 실행**하고, 기존 [`Bun.RedisClient`](https://bun.com/docs/runtime/redis)로 접속합니다. 별도 Redis 설치나 컨테이너 없이 SQLite에 캐시, 세션, 카운터, 작업 큐를 저장하고 Pub/Sub으로 메시지를 주고받을 수 있습니다.

**DB 파일 하나당 서버 인스턴스 하나**를 사용합니다. **Bun 1.5.0** 이상이 필요하며, Bun 1.5.0과 RESP3 환경에서 검증했습니다.

[빠른 시작](#빠른-시작) · [성능](#성능) · [호환 범위](#호환-범위) · [설정](#설정) · [운영](#운영) · [테스트](#테스트)

## 빠른 시작

```sh
bun add bundis
```

이 문서는 bundis **0.6.5** 기준입니다. 이전 버전을 설치했다면 예제를 실행하기 전에 해당 버전이 지원하는 명령과 설정을 확인하세요.

```ts
import { RedisClient } from "bun";
import { embedServer } from "bundis";

const server = embedServer({ port: 0, dbPath: "./data.db" });
const client = new RedisClient(server.url);

try {
  await client.set("session:42", "alice", "EX", 3600);
  console.log(await client.get("session:42")); // "alice"
  console.log(await client.incr("visits"));    // 새 DB에서는 1
} finally {
  client.close();
  server.stop();
}
```

`port: 0`으로 지정하면 운영체제가 빈 포트를 선택합니다. 테스트마다 데이터를 격리하려면 `dbPath: ":memory:"`를 쓰세요. 계속 실행되는 앱에서는 시작할 때 서버 하나를 띄우고 클라이언트를 재사용한 뒤, 앱 종료 시 연결과 서버를 닫습니다.

### 실행 방식 선택

| 방식 | 권장 용도 | 종료 방법 |
|---|---|---|
| `embedServer()` | 테스트, 로컬 개발, 단일 프로세스 앱. SQLite 작업과 앱이 이벤트 루프를 공유합니다. | `server.stop()` |
| `await spawnServer()` | 동기 DB 작업이 앱의 이벤트 루프를 지연시키면 별도 Bun 프로세스로 분리합니다. | `await server.stop()` |
| `bunx bundis` | 여러 Bun 클라이언트가 독립적으로 관리하는 서버 하나를 공유할 때 사용합니다. | SIGINT 또는 SIGTERM |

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

CLI는 준비가 끝나면 표준 출력에 `bundis:ready` 이벤트를 JSON 한 줄로 기록합니다. 일반 로그는 표준 오류로 보냅니다. 위 예시의 접속 주소는 `redis://127.0.0.1:6379`입니다.

## 성능

2026년 12월 17일에 Bun 1.4.5, Apple M5(10코어), 메모리 24 GiB에서 이 저장소의 개발 버전을 측정했습니다. 두 방식 모두 루프백 TCP, 파일 기반 SQLite WAL, 64 MiB 핫 캐시를 사용했습니다. bundis 0.6.5와 Bun 1.5.0 기준으로는 아직 다시 측정하지 않았습니다.

| 실행 방식 | GET 적중(건/초) | SET 덮어쓰기(건/초) | 단건 GET p50 / p99 | 단건 SET p50 / p99 |
|---|---:|---:|---:|---:|
| `embedServer()` | 318,817 | 93,744 | 18.5 / 102.5 µs | 32.8 / 67.5 µs |
| `spawnServer()` | 350,070 | 133,187 | 18.8 / 54.3 µs | 32.5 / 87.2 µs |

키 10만 개에 64바이트 값을 저장했습니다. 처리량은 요청을 최대 100개까지 동시에 보내며 10만 건씩 3회 측정한 중앙값입니다. 단건 응답 시간은 한 번에 하나씩 2만 건을 별도로 측정했습니다. 임베디드 모드에서는 앱과 서버가 같은 이벤트 루프를 쓰므로 실제 앱의 작업량에 따라 결과가 달라집니다.

`spawnServer()`로 측정한 추가 항목입니다.

| 작업 | 결과 |
|---|---:|
| GET, 16 KiB 값, 동시 요청 32개 | 3,527 MB/s |
| MSET, 호출당 키 100개 | 초당 339,252개 키 |
| Pub/Sub, 구독자 50명이 수신한 메시지 합계 | 초당 388,083건 |
| 키 10만 개, 프로세스 시작부터 첫 GET 응답까지 5회 중앙값 | 20.2 ms |

[상세 측정 결과와 방법](./PERFORMANCE.ko.md) · [원본 데이터](./bench/results.json)

## 호환 범위

[명령 목록 테스트](https://github.com/Munsunty/bundis/blob/main/tests/contract/compatibility.test.ts)에서 Bun 1.5.0의 **명령 메서드 204개**에 해당하는 [서버 처리 함수](./src/dispatcher.ts)와 [인자 수 검사](./src/engine/arity.ts)가 있는지 확인합니다. 서버에 등록된 명령은 총 **217개**입니다. `getBuffer()`는 `GET`을 사용하고, 연결 관리 메서드와 `send()` 자체는 별도 명령으로 세지 않습니다. 명령별 세부 옵션, 오류 메시지, 반환값은 Redis와 차이가 날 수 있습니다.

| 영역 | 주요 기능 |
|---|---|
| 문자열과 키 | 조건부 `SET`, `GETEX`, `MGET`, `MSET`, 카운터, `SCAN`, `COPY`, `RENAME`, `DUMP`, `RESTORE`, 만료 시간 |
| 해시 | `HSCAN`, `HSETEX`, `HGETEX`, `HGETDEL`, 필드별 만료 설정과 해제 |
| 리스트와 집합 | 블로킹 팝과 이동, 합집합과 교집합, 순위·점수·사전순 범위 조회, `SORT` |
| 스트림 | `XADD`, `XREADGROUP`, 미확인 메시지 조회, 수신 확인, 재할당, 길이 제한 |
| 메시지와 트랜잭션 | 채널·패턴·샤드 Pub/Sub, `MULTI`, `EXEC`, `DISCARD`, `WATCH`, `UNWATCH` |
| 바이너리와 분석 | `{ buffer: true }` 응답, 비트맵, `BITFIELD`, `LCS`, 위치 검색, HyperLogLog |
| Lua | `EVAL`, `EVALSHA`, `SCRIPT`, `FUNCTION`, `FCALL` |
| 서버 | `HELLO`, `AUTH`, `SELECT`, `INFO`, `CLIENT`, `COMMAND`, `CONFIG`, `MAINT` |

`await client.increx("hits", "EX", 60, "ENX")`는 카운터를 올리고, 만료 시간이 없을 때만 60초 만료를 설정합니다. `RESTORE`처럼 전용 메서드가 없는 명령은 `send()`로 호출합니다. 저장한 바이트를 `Buffer`로 읽으려면 `await client.hget("images", "logo", { buffer: true })`처럼 마지막 인자로 `{ buffer: true }`를 전달하세요.

연결이 끊겼다가 다시 이어지면 클라이언트는 선택했던 DB로 돌아가고 채널을 다시 구독합니다. 패턴 구독은 복원하지 않습니다. 구독, 블로킹 읽기, 독립적인 트랜잭션에는 각각 별도 연결을 사용하세요. 블로킹 중에는 후속 명령을 순서대로 최대 8 MiB까지 보관합니다. 유한 대기 시간의 상한은 2,147,483,647ms입니다.

### 전환 전에 확인할 제약

- **단일 인스턴스**로 동작합니다. 복제, Cluster, Sentinel, 자동 장애 조치, 사용자별 ACL은 지원하지 않습니다. `WAIT`의 복제본 수는 0이고 `DEBUG`는 비활성화됩니다. `OBJECT`와 `LASTSAVE`는 근삿값을 반환합니다. 관리 명령은 일부 옵션만 지원합니다. `CONFIG SET`은 `maint-*`만 실제로 변경하며, 다른 설정은 `OK`를 반환해도 반영되지 않을 수 있습니다.
- **신뢰할 수 있는 Lua 스크립트만** 실행하세요. 필요할 때 JavaScript 패키지 `fengari-web`을 불러오며 호출마다 제한된 Lua 5.3 환경을 만듭니다. `redis.call`, `redis.pcall`, `KEYS`, `ARGV`, 기본 `cjson`을 지원합니다. Redis의 Lua 5.1과 라이브러리, 숫자 처리, 플래그가 다를 수 있습니다. 소스 크기는 1 MiB, 실행량은 약 50만 명령으로 제한하지만 메모리와 개별 명령의 실행 시간은 격리되지 않습니다. 클라이언트를 신뢰할 수 없다면 `scripting: false`로 끄세요. 스크립트 캐시는 최대 1,024개이며 재시작 시 사라집니다. 등록 함수는 파일 DB에 유지됩니다.
- **큰 컬렉션**은 작업량에 주의하세요. 스트림과 소비자 그룹은 SQLite BLOB 하나에 저장되므로 수정할 때 전체를 다시 씁니다. `MAXLEN`이나 `XTRIM`으로 길이를 제한하세요. 일부 리스트 수정, 멤버 순회, 집합 연산, 위치 검색은 전체 컬렉션을 메모리에 올립니다. 키 공간 `SCAN`은 서버당 커서를 최대 4,096개 유지합니다.
- **데이터 이동** 시 `DUMP`는 Redis 바이너리를 반환하고 `client.dump()`는 이를 `Buffer`로 받습니다. `RESTORE`는 bundis가 만든 페이로드를 읽으며 `REPLACE`와 `ABSTTL`을 지원합니다. `IDLETIME`과 `FREQ`는 받기만 하고 사용하지 않습니다. Redis의 압축 인코딩(listpack, intset, quicklist, 압축되거나 정수로 인코딩된 문자열)은 `ERR Bad data format`으로 거부하므로 Redis에서 받은 덤프는 대부분 읽지 못합니다. SQLite 백업은 별도로 관리하세요.

## 설정

`embedServer`와 `spawnServer`에는 옵션을 직접 전달합니다. 둘 다 `password`를 생략하면 `REDIS_PASSWORD`를 읽습니다. 나머지 환경 변수는 CLI에서 사용하며, CLI 플래그가 환경 변수보다 우선합니다.

| 옵션 | CLI 플래그 | 환경 변수 | 기본값 | 설명 |
|---|---|---|---|---|
| `host` | `--host` | `REDIS_HOST` | `127.0.0.1` | 서버가 수신할 주소. |
| `port` | `--port` | `REDIS_PORT` | `6379` | TCP 포트. `0`은 자동 선택. |
| `dbPath` | `--db` | `REDIS_DB_PATH` | `./data.db` | SQLite 파일 또는 `:memory:`. |
| `unix` | `--unix` | `BUNDIS_UNIX` | — | Unix 소켓 절대 경로. TCP를 끔. |
| `tls` | `--tls-cert`, `--tls-key` | `BUNDIS_TLS_CERT`, `BUNDIS_TLS_KEY` | — | TCP 또는 Unix 소켓용 PEM 파일 경로 `{ certFile, keyFile }`. |
| `password` | `--password` | `REDIS_PASSWORD` | — | `AUTH`에 사용할 공용 비밀번호. |
| `databases` | `--databases` | `BUNDIS_DATABASES` | `1` | 논리 DB 수, 1~1,024개. |
| `scripting` | `--scripting` | `BUNDIS_SCRIPTING` | `true` | Lua 실행 여부. CLI는 `on` 또는 `off`. |
| `maxMemoryMb` | `--max-memory-mb` | `REDIS_MAX_MEMORY_MB` | `256` | 메모리 예산(MiB). SQLite 페이지 캐시에 50% 할당. |
| `cacheMb` | `--cache-mb` | `REDIS_CACHE_MB` | `maxMemoryMb / 4` | 핫 캐시 용량(MiB). `0`은 비활성화. |
| `cacheIdleSec` | `--cache-idle` | `REDIS_CACHE_IDLE_SEC` | `300` | 기본 캐시 유휴 시간(초). |
| `reaperIntervalMs` | `--reaper` | `REDIS_REAPER_MS` | `100` | 만료 검사 간격(ms). |
| `maxClients` | `--max-clients` | `REDIS_MAX_CLIENTS` | `10000` | 최대 동시 연결 수. |
| `maintenance` | `--maintenance` | `REDIS_MAINTENANCE` | `auto` | `auto`는 파일 DB에서 워커 사용. `worker`는 파일 필요. `off`는 비활성화. |
| `maint` | `--maint-<name> <value>` | — | — | 워커 초기 설정. 운영 항목 참고. |

### 연결과 논리 DB

기본 주소는 루프백입니다. 네트워크와 소켓 접근 권한을 제한하고 외부 연결에는 TLS와 비밀번호를 설정하세요. 비밀번호를 설정하면 `server.url`에 포함되므로 로그에 남기지 마세요. 사설 인증 기관을 사용하면 클라이언트의 `tls` 옵션에 CA 인증서를 전달합니다.

기존 파일은 단일 DB 키 형식을 유지합니다. 논리 DB를 여러 개 사용하려면 **빈 파일**에서 시작하고 다시 열 때 같은 개수를 지정하세요. `databases: 16`으로 시작했다면 TCP에서 `new RedisClient(server.url + "/2")`로 DB 2에 연결하거나 `await client.send("SELECT", ["2"])`를 실행할 수 있습니다. `FLUSHDB`는 현재 DB만, `FLUSHALL`은 모든 DB를 비웁니다. 채널과 등록 함수는 DB 간에 공유됩니다. URL에 지정한 DB가 서버에 없으면 `connect()`가 `ERR DB index is out of range`로 실패합니다.

## 운영

### 저장과 유지보수

SQLite는 WAL과 `synchronous=NORMAL`을 사용합니다. 파일 하나에 서버 하나만 쓰기를 수행할 수 있습니다. 파일 DB는 기본적으로 유지보수 워커를 사용합니다. 워커는 만료·삭제된 행을 정리하고 WAL 체크포인트를 수행하며 빈 페이지를 디스크에 반환합니다. 잠금 파일 `<db>.lock`은 다른 서버가 같은 파일을 여는 것을 막습니다.

**유지보수 중에는 성공 응답을 받은 쓰기가 아직 메모리에만 남아 있을 수 있습니다.** 읽기에는 즉시 반영되고 정상 종료하면 SQLite에 저장됩니다. 반영 전에 프로세스가 비정상 종료되면 해당 쓰기가 유실될 수 있습니다. `maintenance: "off"`로 설정하면 SQLite에 직접 쓰며 이벤트 루프에서 동기적으로 정리합니다. 중요한 데이터는 별도로 백업하세요.

핫 캐시는 문자열을 쓸 때 갱신되며 재시작하면 비어 있습니다. 최근에 사용한 항목을 우선 유지하고 접근 빈도에 따라 유휴 시간을 조정합니다. `INFO Cache`에서 항목 수, 적중 횟수, 축출 횟수를 확인할 수 있습니다. 메모리 예산은 캐시와 버퍼 크기를 정하는 기준이며 전체 프로세스 사용량은 예산을 초과할 수 있습니다.

```ts
await client.send("CONFIG", ["SET", "maint-flush-budget-ms", "2"]);
await client.send("MAINT", ["RUN"]);
console.log(await client.send("MAINT", ["STATUS"]));
```

<details>
<summary>워커 설정과 문제 해결</summary>

| 매개변수 | 기본값 | 설명 |
|---|---|---|
| `maint-enabled` | `yes` | 자동 정리 여부. 꺼도 `MAINT RUN`으로 실행 가능. |
| `maint-interval-sec` | `60` | 정기 실행 간격(초). `0`은 비활성화. |
| `maint-expired-threshold` | `10000` | 정리를 시작할 만료·삭제 키 수. `0`은 비활성화. |
| `maint-max-run-ms` | `5000` | 워커 실행 시간 한도(ms). |
| `maint-chunk-rows` | `2000` | 트랜잭션당 삭제할 행 수. |
| `maint-buffer-max-mb` | `64` | 워커에 조기 종료를 요청할 버퍼 크기(MiB). |
| `maint-flush-budget-ms` | `5` | 버퍼를 한 번에 반영할 시간 예산(ms). |
| `maint-vacuum-step-pages` | `256` | 한 번에 반환할 페이지 수. `0`은 비활성화. |
| `maint-maxkeys` | `0` | 키 개수 기준. `0`은 비활성화. |
| `maint-maxdisk-mb` | `0` | 디스크 용량 기준(MiB). `0`은 비활성화. |
| `maint-eviction-policy` | `noeviction` | `volatile-ttl`은 한도 초과 시 곧 만료될 키부터 축출. |
| `maint-evict-batch` | `1000` | 주기당 최대 축출 키 수. |

- 디스크 공간 반환에는 `auto_vacuum=INCREMENTAL`이 필요합니다. 워커 모드로 새 파일을 생성하면 자동 적용됩니다. 이전 파일에서 오프라인 `VACUUM` 작업을 계획하기 전에 `INFO`의 `disk_auto_vacuum`을 확인하세요.
- 컬렉션을 삭제하면 만료 상태로 표시합니다. 정리 전에 같은 키를 다시 사용하면 이전 행을 동기적으로 삭제할 수 있습니다. `FLUSHALL` 비용은 키 개수에 비례합니다.
- 워커 시작에 실패하면 `INFO`에 `maint_worker:failed`와 원인이 표시됩니다. 쓰기는 SQLite에 직접 수행됩니다.

</details>

### 번들 배포

Bundis는 TypeScript 소스로 배포됩니다. `bun build`로 압축한 번들에서도 임베디드 워커가 동작합니다. `spawnServer`에는 디스크의 CLI 파일이 필요합니다. 번들에서는 `cliPath: "node_modules/bundis/src/cli.ts"`처럼 설치된 파일의 경로를 지정하세요. `bunPath`로 Bun 실행 파일을, `readyTimeoutMs`로 시작 대기 시간(기본 10초)을 설정합니다.

## 테스트

저장소를 내려받은 뒤 의존성을 설치하고 로컬 검증을 실행합니다. 테스트는 임시 DB와 실제 Bun 클라이언트를 사용합니다.

```sh
bun install
REDIS_URL='' BUNDIS_TEST_REDIS_URL='' bun --no-env-file test
REDIS_URL='' BUNDIS_TEST_REDIS_URL='' bun --no-env-file run test:worker
bun run typecheck
bun run lint
```

`bun run check`는 Bun 내장 검사기로 같은 타입 검사를 실행합니다. 실제 Redis와 비교하려면 테스트용 Redis 8.2 인스턴스를 사용하세요. 이 테스트는 고유 접두사가 붙은 키를 쓰고 Lua 실행, 메시지 발행, 바이너리 복원을 수행한 뒤 테스트 키를 삭제합니다. `BUNDIS_TEST_REDIS_URL`이 없으면 `REDIS_URL`을 사용합니다.

```sh
BUNDIS_TEST_REDIS_URL=redis://127.0.0.1:6379 BUNDIS_TEST_REDIS8=1 \
  bun --no-env-file test tests/contract/differential.test.ts
```

Redis 8.2.3과 성공 요청 190개, 오류 요청 11개를 비교하고 복원한 데이터 8개 항목을 확인합니다. TLS 테스트는 OpenSSL이 설치되어 있으면 임시 인증서를 생성합니다.

## 라이선스

[MIT](./LICENSE) © Munsunty
