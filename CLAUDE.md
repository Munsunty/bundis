# CLAUDE.md — bun-resp-sqlite

> SQLite를 저장 엔진으로 쓰는 RESP 호환 서버.
> 클라이언트는 항상 순정 `Bun.RedisClient`로 접속한다.
> 이 문서는 **설계의 단일 진실(SSOT)** 이다. 구현은 Claude Code에서 별도로 진행한다.

---

## 0. 한 줄 정의

`Bun.RedisClient`(RESP3 클라이언트)가 보내는 wire protocol을, Bun의 TCP 또는 Unix 소켓 서버가 받아 SQLite로 처리하고 RESP로 응답한다. **서버는 클라이언트를 흉내 내지 않는다 — 프로토콜에 응답할 뿐이다.**

```
┌────────────────────┐   RESP3 over TCP    ┌──────────────────────────────┐
│  Bun.RedisClient   │ ──────────────────▶ │  bun-resp-sqlite (this)      │
│  (순정, 무수정)     │ ◀────────────────── │  Bun.listen() + bun:sqlite   │
└────────────────────┘   RESP3 replies      └──────────────────────────────┘
       애플리케이션                                   같은 머신/별도 프로세스
```

---

## 1. 목적과 비목적 (Scope SSOT)

### 목적
- Bun 1.5.0의 순정 `Bun.RedisClient`가 개발·운영 환경에서 단일 인스턴스에 접속한다. 지원 런타임은 Bun 1.5.0 이상이다.
- `embedServer()`는 앱 프로세스 안에서, `spawnServer()`와 CLI는 별도 Bun 프로세스에서 같은 서버를 실행한다. Redis 설치나 컨테이너가 필요 없다.
- 기본 저장소는 SQLite WAL이다. 테스트용 `:memory:`는 종료 시 데이터를 버린다. 파일 DB의 유지보수 중 쓰기 내구성은 §5.4를 따른다.
- 클라이언트 측 메서드는 Bun이 제공하고 서버는 RESP3를 처리한다. Lua 실행 시에만 JS 패키지 `fengari-web`을 로드한다.

### 범위 밖
- Cluster, Sentinel, 복제, 고가용성, 자동 장애 조치, DB 파일을 공유하는 복수 서버.
- 다른 런타임·클라이언트 및 Redis 운영 관리 기능 전체와의 동등성.

---

## 2. 호환성 계약 (Compatibility Contract — 가장 중요한 SSOT)

호환성의 기준은 **"클라이언트 메서드를 다 구현했는가"가 아니라 "클라이언트가 보내는 바이트에 올바른 바이트로 답하는가"** 이다. 아래 4개 계층을 모두 만족해야 "완전 호환"이 성립한다.

### 2.1 프로토콜 계층 — RESP3 필수
`Bun.RedisClient`는 RESP3를 사용한다. 따라서:
- 서버는 `HELLO 3` 핸드셰이크에 응답해야 한다. RESP2만 구현하면 응답 타입이 어긋난다.
- RESP3 고유 타입을 낼 수 있어야 한다: Null(`_`), Boolean(`#`), Map(`%`), Set(`~`), Double(`,`), Verbatim 등.
- 클라이언트의 자동 타입 변환 규칙(아래 §2.4)을 서버 응답이 유발해야 한다.

### 2.2 핸드셰이크/연결 계층 — 연결 성립의 전제
클라이언트가 connect 시 호출하는 명령은 **명령 처리 이전에** 반드시 응답해야 한다. 하나라도 빠지면 핸드셰이크에서 막힌다.

| 명령 | 역할 | 1차 구현 |
|---|---|---|
| `HELLO [3] [AUTH ...]` | 프로토콜 협상 + 서버 정보 Map 반환 | **필수** |
| `AUTH` | 인증 (URL에 자격증명 있을 때) | **필수** (no-auth면 OK 반환) |
| `PING` | 헬스체크 / keepalive | **필수** |
| `SELECT` | 연결별 DB 선택 | 기본 DB 0. 새 파일에서 `databases`로 1~1024개 설정 가능 |
| `INFO` | 서버 메타데이터 | **필수** (최소 필드) |
| `QUIT` | 연결 종료 | **필수** |
| `CLIENT` | 클라이언트 설정 및 조회 | `SETINFO`, `SETNAME`, `GETNAME`, `ID`, `INFO`, `LIST`, `UNBLOCK` |

> 이 명령들은 클라이언트 문서상 **자동 파이프라이닝이 비활성화**되는 명령군에 속한다(`AUTH`/`INFO`/`QUIT`/`SELECT`/`MULTI`/`EXEC`/`WATCH` 등). 서버는 이들을 단건 동기 응답으로 처리한다고 가정해도 된다.

URL에 DB 번호가 있으면 클라이언트는 `SELECT` 응답까지 받은 뒤 연결을 완료한다. 서버가 거부하면 `connect()`가 실패한다. 재접속할 때 클라이언트는 마지막으로 확인된 DB에 `SELECT`를 다시 보내고(`MULTI` 안에서 실행된 `SELECT` 포함) 채널을 다시 구독한다. 패턴 구독은 복원하지 않는다. 서버는 핸드셰이크 직후의 `SELECT`와 `SUBSCRIBE`에 평소와 같은 응답을 낸다.

### 2.3 명령 계층 — 커버리지가 곧 호환성
전용 메서드가 있는 명령은 반드시 지원한다. 나머지는 클라이언트가 `send(CMD, args[])`로 raw 전송하므로, **서버 입장에서는 전용/raw 구분이 없다 — 모두 같은 RESP 배열로 도착한다.** 즉 호환성 확장 = 명령 디스패치 테이블에 케이스 추가.

Bun 1.5.0 런타임의 명령 메서드 204개를 `tests/contract/compatibility.test.ts`에서 추출해 `src/dispatcher.ts` 및 `src/engine/arity.ts`와 대조한다. `getBuffer`는 `GET`과 같은 명령을 보내며 1.5부터 지원 중단으로 표기된다. 연결·복제 메서드와 `send`는 독립 명령 수에서 제외한다. 옵션별 차이와 운영상 제약은 [README](./README.ko.md#전환-전에-확인할-제약)에 기록한다.

### 2.4 응답 타입 변환 계약 — 어긋나면 "호환"이 깨지는 지점
클라이언트는 RESP 응답을 JS 값으로 자동 변환한다. 서버는 **정확히 그 변환을 유발하는 RESP 타입**을 내야 한다. 이게 호환성의 가장 미묘한 부분.

| 클라이언트 기대 JS | 서버가 보낼 RESP 타입 |
|---|---|
| number | Integer (`:`) |
| string | Bulk/Simple String (`$`/`+`) |
| `null` | Null Bulk / RESP3 Null (`_`) |
| array | Array (`*`) |
| boolean | RESP3 Boolean (`#`) |
| object(map) | RESP3 Map (`%`) |
| array(set) | RESP3 Set (`~`) |
| Buffer (`{ buffer: true }`) | Bulk String (`$`), 응답의 모든 깊이에서 바이트 그대로 |
| Error throw | Error (`-`) + 코드 |

**명령별 특수 변환(반드시 준수):**
- `EXISTS`와 `SISMEMBER`는 정수 응답을 보낸다. 순정 클라이언트의 전용 메서드가 boolean으로 변환하고 `send`는 정수로 받는다.
- `{ buffer: true }` 옵션(메서드 78개와 `send`)은 응답 안의 Bulk String을 전부 Buffer로 받는다. 서버는 같은 Bulk String을 내되 **바이너리 안전**해야 한다(임의 바이트 보존). `getBuffer()`는 같은 `GET`을 보내는 이전 형태다.
- `DUMP`는 Bulk String으로 응답하고 클라이언트는 항상 Buffer로 받는다. `RESTORE`는 그 바이트를 인자로 그대로 받는다.
- `INCREX`는 `[값, 증가량]` 배열로 응답한다. 전용 메서드 `increx()`가 숫자 쌍으로 돌려준다.

**에러 코드 계약:** 클라이언트는 `error.code`로 분기한다. 서버 에러 응답은 클라이언트가 아는 코드로 매핑되어야 한다:
- `ERR_REDIS_CONNECTION_CLOSED`, `ERR_REDIS_AUTHENTICATION_FAILED`, `ERR_REDIS_INVALID_RESPONSE`.
- 핸드셰이크 실패는 원인별로 전달된다. `HELLO`/`AUTH`의 오류 응답은 `ERR_REDIS_AUTHENTICATION_FAILED`와 서버 문구(`WRONGPASS ...`), URL의 DB에 대한 `SELECT` 거부는 `ERR_REDIS_INVALID_COMMAND`, 구독 연결이 받은 오류 응답은 `ERR_REDIS_SERVER_ERROR`가 된다.
- 연결 수 초과 거절은 Redis와 같은 문구 `ERR max number of clients reached`를 쓴다. 클라이언트는 재접속 중에 이 문구를 재시도할 거절로 처리한다.
- 일반 명령 에러는 표준 RESP 에러 프리픽스(`ERR`, `WRONGTYPE`, `WRONGPASS` 등)로.

---

## 3. 아키텍처 (메타 설계)

### 3.1 레이어 경계
각 레이어는 한 가지 책임만 진다. 위→아래 단방향 의존.

```
┌─────────────────────────────────────────────────────────────┐
│ L1  Transport      Bun.listen() 소켓 서버 / 소켓 수명주기      │
│        ▼            (바이트 in/out, 연결당 상태)               │
│ L2  RESP Codec     RESP3 파서(스트리밍) + 직렬화기            │
│        ▼            (바이트 ↔ Command / Reply)                │
│ L3  Connection     연결당 상태기계: handshake→ready→subscribe │
│        ▼            (HELLO/AUTH/SELECT, 모드 전환)             │
│ L4  Dispatcher     명령 라우팅 테이블 (CMD → Handler)         │
│        ▼            (arity 검증, 미지원 명령 에러)            │
│ L5  Command Engine 명령별 의미론 (KV/Hash/Set/Expire...)      │
│        ▼                                                       │
│ L6  Storage        StorageEngine 인터페이스 (추상)            │
│        ▼            └─ SqliteStorage (bun:sqlite, WAL)        │
│ L7  Side-systems   ExpiryReaper / PubSubHub / TxnContext     │
└─────────────────────────────────────────────────────────────┘
```

### 3.2 의존성 역전 — Storage는 추상 경계
`Command Engine`은 SQLite를 모른다. `StorageEngine` 인터페이스에만 의존한다. 이렇게 두면 (1) 테스트 시 인메모리 mock 교체, (2) 후일 다른 저장 엔진 실험이 열린다. **단, 이 추상화에 Redis 고유 개념을 그대로 노출하지 않는다** — KV/필드맵/정렬셋 같은 저장 원형(primitive)만 올린다.

```
StorageEngine (interface = 저장 SSOT)
  ├─ kvGet/kvSet/kvDel/kvExists
  ├─ fieldGet/fieldSet/fieldDel        (hash 계열의 저장 원형)
  ├─ memberAdd/memberRem/memberHas     (set 계열의 저장 원형)
  ├─ expireSet/expireGet/sweepExpired  (TTL)
  └─ withTransaction(fn)               (원자 단위)
        │
        └─ SqliteStorage  (bun:sqlite, WAL 모드)
```

### 3.3 왜 이 경계인가
- **RESP Codec과 Command Engine을 분리**: 프로토콜 버그와 의미론 버그를 독립적으로 잡을 수 있다. RESP 파서는 명령이 뭔지 몰라도 된다.
- **Connection 상태기계를 독립 레이어로**: Pub/Sub 모드 전환, 핸드셰이크 진행을 한 곳에서 관리. subscribe가 연결을 "점유"하는 Redis 의미론을 여기서 강제.
- **Dispatcher를 테이블로**: 명령 추가가 곧 호환성 확장이므로, 확장 지점을 한 파일에 모은다(§7 확장 경로의 핵심).

---

## 4. 네트워킹 설계 (Bun 네트워킹 매핑)

요구된 Bun 네트워킹 API를 이 시스템의 어디에 쓰는지/안 쓰는지 명확히 한다. **남용하지 않는 것도 설계다.**

| Bun API | 이 시스템에서의 역할 | 채택 |
|---|---|---|
| **TCP** (`Bun.listen`/`Bun.connect`) | **주 전송 계층.** RESP는 TCP 위에서 동작. 서버 소켓 = `Bun.listen`. | **핵심** |
| **Unix 소켓과 TLS** | 절대 경로 `unix`와 PEM 경로 `tls`를 사용한다. TLS는 TCP와 Unix 소켓 양쪽에 적용한다. | 지원 |
| **WebSockets** | 선택적 게이트웨이. 브라우저/엣지에서 RESP-over-WS가 필요할 때 L1에 어댑터로 추가. 1차 비채택. | 확장 옵션 |
| **UDP** | RESP는 순서·신뢰성 보장이 필요해 UDP 부적합. **사용 안 함.** (모니터링 메트릭 push 등 부수 용도만 검토) | 비채택 |
| **DNS** | 클라이언트 접속 호스트 해석에만 관여. 서버는 보통 bind 주소 고정이라 직접 호출 적음. | 부수 |
| **Fetch** | RESP 경로와 무관. 운영용 HTTP 헬스/메트릭 엔드포인트(`/healthz`, Prometheus)에만 선택 사용. | 부수 |

### 4.1 TCP 서버 핵심 요구사항
`Bun.listen({ socket: { data, open, close, error } })` 기반. 연결당 다음을 보장:

1. **스트리밍 파싱**: TCP는 메시지 경계가 없다. `data` 콜백은 임의 청크로 쪼개져 들어온다. RESP 파서는 **연결별 누적 버퍼**를 두고, 완전한 명령이 모일 때까지 보류 → 완성될 때마다 디스패치. (RESP의 길이 프리픽스가 이걸 가능케 함.)
2. **파이프라이닝 순서 보장**: 한 청크에 여러 명령이 있으면 **도착 순서대로 처리하고 응답도 그 순서로** 한다. 클라이언트의 자동 파이프라이닝이 이걸 전제로 하므로, 순서가 뒤바뀌면 호환이 깨진다. → 연결별 직렬 처리 큐.
3. **연결별 상태 격리**: handshake 완료 여부, 선택된 DB, 인증 상태, subscribe 채널 집합을 **소켓별로** 보관(`socket.data`).
4. **백프레셔**: `socket.write` 반환값/`drain` 처리. 대량 응답 시 버퍼 폭주 방지. 음수 반환은 더 쓸 수 없는 소켓(종료 중이거나 닫힘)이므로 길이로 쓰지 않고 연결을 닫힌 것으로 처리한다.
5. **종료 시 전송 보장**: `QUIT`이나 치명적 프로토콜 오류로 연결을 닫을 때, 아직 보내지 못한 응답을 `socket.end(data)`로 넘겨 전부 전송한 뒤 닫는다. 연결 수 초과 거절 문구도 같은 방식으로 보낸다. 닫는 중인 연결의 나머지 파이프라인은 실행하지 않는다.

---

## 5. 저장소 설계 (SQLite 스키마 SSOT)

### 5.1 설계 원칙
- **타입 통합 vs 분리**: Redis 타입(string/hash/set/zset)을 **키 메타 + 타입별 값 테이블**로 표현. 단일 거대 테이블은 zset 정렬·set 멤버십에서 인덱스가 꼬이므로, **메타는 통합 / 값은 타입별 분리**가 균형점.
- **TTL은 컬럼 + 스위퍼**: 만료 시각을 epoch ms로 저장. Redis의 lazy+active 만료를 모사(§5.3).
- **원자성은 SQLite 트랜잭션**: `INCR`, `SETNX`, `MSET`, `MULTI/EXEC`를 트랜잭션 한 단위로.

### 5.2 스키마 개요
```
keys        (key PK, type, expire_at_ms NULL)         -- 모든 키의 메타 + TTL
kv          (key PK→keys, value BLOB)                  -- string 또는 stream (그룹·미확인 메시지 포함)
hash_fields (key, field, value BLOB, PK(key,field))    -- hash
field_expiry(key, field, at, PK(key,field))            -- hash 필드 만료 시각
function_libraries(source)                             -- 저장된 Lua 함수 라이브러리
bundis_settings(databases)                             -- 다중 DB 파일의 DB 수
set_members (key, member, PK(key,member))              -- set
list_items  (key, seq, value BLOB, PK(key,seq))        -- list; seq는 연속 정수 구간(양끝 push/pop 전용)
zset_members(key, member, score, PK(key,member))       -- zset; + INDEX(key,score,member)
                                                       --   동점 score는 member 사전순 → 순서 결정성
```
- `value`는 BLOB — `getBuffer()`의 바이너리 안전성과 임의 바이트 보존을 위해 TEXT가 아닌 BLOB.
- `keys`에서 타입 충돌 시 `WRONGTYPE` 에러(Redis 의미론).
- WAL 모드 필수 — 단일 프로세스 내 동시 읽기/쓰기 처리량 확보.

단일 DB는 기존 키 형식을 유지한다. 다중 DB는 `storage/databases.ts`에서 키 앞에 DB 번호를 붙여 캐시·잠금·대기열·저장소가 같은 키를 사용한다. 새로 활성화할 때는 빈 DB가 필요하다. 다시 열 때 개수가 다르면 시작을 거부한다.

### 5.3 만료(TTL) 의미론 — 동등 효과의 핵심
Redis 체감과 맞추려면 **두 경로 모두** 구현:
1. **Lazy(읽기 시점)**: `GET`/`EXISTS` 등에서 `expire_at_ms <= now`면 즉시 미존재 취급 + 삭제. 만료 키가 응답에 새어나가지 않게.
2. **Active(주기 스위프)**: `ExpiryReaper`가 주기적으로 만료 행 일괄 삭제. 안 하면 `DBSIZE`·디스크가 어긋남.

해시 필드 TTL은 별도 인덱스로 관리한다. 가장 이른 만료 시각이 지나면 명령 배치 시작 시와 주기적 정리 시 만료된 필드를 제거한다.

`bun:sqlite`는 동기 API라 단일 프로세스 내 원자성 추론이 단순하다. **단일 writer 가정**을 계약에 명시(여러 서버 프로세스가 같은 .db 파일을 공유하지 않는다).

### 5.4 백그라운드 유지보수 (worker 모드, 기본값 `--maintenance auto`)
삭제는 SQLite에서 동기이고 서버는 단일 스레드라, 큰 키 삭제가 모든 연결을 멈춘다. worker 모드는 이를 이벤트 루프 밖으로 뺀다.
- **기본값 `auto`**: 파일 DB면 켜지고, `:memory:`면 조용히 꺼진다(worker가 같은 DB에 두 번째 연결을 열 수 없음). `off`로 끌 수 있고, `worker`는 강제로 켠다(`:memory:`면 경고).
- **논리/물리 삭제 분리**: 비-string 키의 `DEL`/`UNLINK`와 `FLUSHALL`은 `expire_at_ms = 0` 표시(tombstone)만 한다. 클라이언트에게는 즉시 없는 키다.
- **사이클**: NORMAL → (축출 표시) → IDLE → FLUSHING → NORMAL. IDLE 동안 별도 스레드(`sidecar/maint-worker.ts`)가 자기 연결로 만료/tombstone 키를 chunk 단위로 지우고, `incremental_vacuum`과 WAL checkpoint를 한다.
- **IDLE 쓰기 버퍼**: IDLE 동안 메인 스레드는 SQLite에 쓰지 않는다(`storage/overlay.ts`). 쓰기는 키 단위 버퍼(tombstone / 전체 교체 / 필드·멤버·리스트 끝 연산 delta + TTL override)에 쌓이고, 읽기는 "버퍼 우선, 없으면 SQLite"로 합친다(WAL이라 동시 읽기 가능). worker가 끝나면 버퍼를 시간 예산 단위로 SQLite에 반영한다. IDLE 중 건드리지 않은 cold 키는 SQLite에 그대로 있고, hot cache는 write-through라 되내릴 것이 없다.
- **경계 조건**: worker는 사이클 시작 전 cutoff 이하로 만료된 키만 지운다. 이런 키는 오버레이에서도 이미 없는 키라 버퍼가 그 행에 의존하지 않는다. 다음 사이클은 버퍼가 빈 뒤에만 시작한다.
- **런타임 조절**: 모든 파라미터는 `CONFIG SET maint-*`로 바꾸고 `CONFIG GET` / `INFO`(# Maintenance) / `MAINT STATUS`로 본다. `MAINT RUN`은 즉시 사이클을 시작한다.
- **불변식의 런타임 강제**: "IDLE 중 메인 연결은 쓰지 않는다"를 `Statement.readonly`(sqlite3_stmt_readonly)로 검사한다. 오버레이가 버퍼링 중이고 반영 중이 아닐 때 쓰기 문장이 `#stmt()`를 지나면 `WriteGuardError`를 던진다(조용한 정합성 손상 대신 명시적 `ERR`). 모든 데이터 SQL은 `#stmt()`를 지나야 한다.
- **배포 형태(번들) 계약**: bundis는 TS 소스로 배포되어 소비자의 번들러·tsc를 그대로 통과한다. 따라서
  (1) worker는 파일 경로가 아니라 `runJob.toString()`으로 만든 Blob URL에서 띄운다. `runJob`은 자기 완결적이어야 한다(모듈 바깥 값·import 참조 금지, `Database`는 인자로 받음).
  (2) Bun 버전별 API(`Statement.readonly`, `Worker.unref` 등)는 구조적 캐스트로 읽어, 오래된 `@types/bun`이나 DOM lib에서도 컴파일되게 한다(`tsconfig.consumer.json`).
  (3) worker가 준비(ready)를 알리기 전이나 실패한 뒤에는 사이클을 시작하지 않는다. 받아 줄 worker 없이 오버레이가 버퍼링을 시작하면 쓰기가 메모리에 무한히 쌓인다.
  (4) `spawnServer`는 디스크의 `cli.ts`가 필요하다. 번들에서는 `cliPath`를 받거나 원인을 명시한 에러를 던진다.
- **계약 변경점**: (1) 단일 writer는 `EXCLUSIVE` 잠금 대신 `<db>.lock` 파일(pid)로 강제한다. (2) **IDLE 중 버퍼된 쓰기는 반영 전까지 메모리에만 있다.** 정상 종료는 반영 후 닫지만, 비정상 종료 시 유실된다(수용한 트레이드오프).

---

## 6. 연결 상태기계 & 부가 시스템

### 6.1 Connection 상태
```
        connect
           │
           ▼
     ┌───────────┐  HELLO/AUTH/SELECT ok   ┌────────┐
     │ HANDSHAKE │ ──────────────────────▶ │ READY  │
     └───────────┘                         └────┬───┘
                                                │ SUBSCRIBE
                                                ▼
                                         ┌──────────────┐
                                         │  SUBSCRIBED  │ (명령 제한 모드)
                                         └──────────────┘
```
- 비밀번호가 설정된 서버는 인증 전에 `AUTH`, `HELLO`, `QUIT`, `RESET`만 받는다. `RESET`은 인증·구독·선택 DB·트랜잭션 상태를 초기화한다.
- 구독 중에는 구독 및 해제 명령, `PUBSUB`, `PING`, `QUIT`, `RESET`을 허용한다. 일반 명령은 별도 연결을 사용한다. 순정 클라이언트는 구독 연결에서 오류 응답을 받으면 그 명령을 거부하고 연결을 닫는다.
- 블로킹 명령은 `sidecar/waiters.ts`가 연결별로 관리한다. 쓰기 후 FIFO 순서로 재시도하고 타임아웃, 연결 종료, `CLIENT UNBLOCK`을 처리한다. 대기 중 후속 명령은 연결당 8 MiB 한도로 보관한다.

### 6.2 Pub/Sub (1차 포함)
- `PubSubHub`: 채널 → 구독 연결 집합. `PUBLISH`가 해당 채널 구독 연결들에 메시지 푸시.
- **단일 프로세스 메모리 허브**로 1차 구현(같은 서버에 붙은 연결 간 전달). 다중 프로세스 브로드캐스트는 비목적.
- 메시지 푸시는 RESP3 push 타입(`>`)으로. 클라이언트 `subscribe(channel, (msg, ch) => {})` 콜백과 정합.

### 6.3 Transaction (1차 포함, 최소)
- `MULTI` → 연결별 `TxnContext`에 명령 큐잉 시작. `EXEC` → SQLite 트랜잭션으로 일괄 실행 후 결과 배열 반환. `DISCARD` → 큐 폐기.
- `WATCH`는 물리 키의 버전과 존재 여부를 확인한다. 변경이나 만료로 감시가 무효화되면 `EXEC`는 null을 반환한다. 큐에 넣는 단계에서 명령이나 인자 수가 잘못되면 `EXECABORT`로 중단한다.

---

## 7. 명령 확장과 실행 제약

- 명령을 추가할 때 디스패처, 인자 수, 쓰기 여부, 키 위치, 저장소 계층과 계약 테스트를 함께 갱신한다.
- 스트림과 소비자 그룹을 한 BLOB에 저장하므로 갱신할 때 스트림 전체를 다시 쓴다. 대용량에서는 길이를 제한하고 실제 작업 부하로 검증한다.
- `DUMP`는 압축하지 않은 RDB 객체를 내보내고 `RESTORE`는 그 형식만 읽는다. Redis의 압축 인코딩(listpack, intset, quicklist, LZF, 정수 문자열)은 추측하지 않고 `Bad data format`으로 거부한다. 스트림 노드는 Redis의 공유 필드·ID 차분 배치도 읽는다.
- Lua는 호출별 새 인터프리터를 사용한다. `redis.call`, `redis.pcall`, 기본 `cjson`과 등록 함수를 지원한다. 스크립트 캐시는 일시적이고 함수 라이브러리는 파일에 저장한다. 스크립트 메모리는 격리되지 않으므로 신뢰할 수 있는 코드만 허용하며 필요하면 `scripting: false`로 끈다.
- `DEBUG`는 거부하며 `WAIT`는 복제본이 0개인 단일 인스턴스로 동작한다. `INFO`·`CLIENT`·`COMMAND`·`OBJECT`·`CONFIG` 등은 일부 기능만 구현한다.

---

## 8. 테스트 전략 (호환성 검증 SSOT)

호환성은 "주장"이 아니라 "통과한 통합 테스트"로만 증명된다.

- **계약 테스트**: 서버를 `Bun.listen`으로 띄우고, **순정 `new RedisClient(thisServerUrl)`** 로 모든 지원 명령을 호출. 클라이언트가 반환하는 **JS 값의 타입과 값**을 단언. (메서드 흉내가 아니라 wire 호환을 검증하는 유일한 방법.)
- **타입 변환 테스트**: `EXISTS`/`SISMEMBER` → boolean, `GET` 미존재 → `null`, `{ buffer: true }` → Buffer, hash → 배열/객체 등 §2.4 표를 그대로 테스트 케이스화.
- **연결 수명주기 테스트**: 핸드셰이크 거부 사유, 서버가 끊은 뒤의 DB 복원과 재구독, 같은 포트 재시작, 종료 시 응답 전달을 순정 클라이언트와 원시 소켓으로 확인한다.
- **파이프라인 테스트**: `Promise.all([...여러 명령])`로 자동 파이프라이닝을 유발하고 순서·정확성 단언.
- **만료 테스트**: `EXPIRE` 후 lazy/active 양 경로에서 미존재 확인.
- **재시작 영속성 테스트**: set → 서버 재시작 → get 생존 확인.
- **차분 테스트(선택)**: 동일 명령 시퀀스를 진짜 Redis와 이 서버에 각각 던져 클라이언트 반환값 비교.
- **worker 모드 반복 실행**: `bun run test:worker`는 계약 테스트 전체를 worker 유지보수 모드로 다시 돌린다. 정리 사이클을 쉬지 않고 돌려서 명령이 IDLE·FLUSHING·NORMAL 상태에 고루 걸치게 하고, 런타임 쓰기 검사가 그 전체를 감시한다. 저장 계층이나 명령을 바꾸면 두 모드 모두 통과해야 한다.

---

## 9. 개발 스택 / 규약

- 런타임: **Bun 1.5.0** 이상(`engines.bun`). 저장소와 소켓은 내장 API를 쓰고 Lua는 `fengari-web`을 사용한다.
- 언어: **TypeScript** (strict). 명령 핸들러 시그니처는 타입으로 고정.
- 정적 검사: `bun run typecheck`(tsc, 소비자 설정 포함), `bun run check`(Bun 내장 검사기로 같은 두 설정), `bun run lint`.
- 코드 구현은 **Claude Code에서** 진행. 본 문서는 설계·경계·계약만 규정한다.
- 우선순위 충돌 시 판단 기준: **호환성 계약(§2) > 데이터 정합성 > 성능.**

---

## 10. 핵심 의사결정 요약 (왜 이렇게 했나)

| 결정 | 이유 |
|---|---|
| 순정 클라이언트와 임베디드 서버 | 앱 안에 서버를 띄워도 같은 RESP 경로를 사용한다. |
| RESP3 필수 | 클라이언트가 RESP3로 말함. RESP2만 하면 타입 변환이 어긋남. |
| TCP 또는 Unix 소켓, 선택적 TLS | 순서가 보장되는 전송과 로컬 배포를 지원한다. |
| Storage 추상 경계 | 명령 엔진이 SQLite에 직접 의존하지 않도록. 테스트·교체 가능성 확보. |
| 메타 통합 / 값 타입별 분리 | 단일 테이블은 zset·set에서 인덱스가 꼬임. 균형점. |
| TTL lazy+active 양쪽 | Redis 체감 일치. 한쪽만 하면 DBSIZE·디스크 어긋남. |
| 단일 writer 가정 명문화 | SQLite 동시성 모델과 원자성 추론을 단순화. 다중 프로세스 공유는 비목적. |
| 호환성=디스패치 테이블 확장 | 명령 추가가 선형 확장이 되도록 확장 지점을 한 곳에 집중. |