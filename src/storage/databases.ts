import type { StorageEngine } from "./types";

// Single-DB files retain their original key format. Multi-DB files prefix every
// key (including DB 0) before WATCH/cache/overlay. The third byte ensures an
// empty key sorts after the two-byte database prefix.
export function physicalKey(db: number, key: Uint8Array) {
  const out = new Uint8Array(key.length + 3);
  out[0] = db >>> 8;
  out[1] = db & 255;
  out.set(key, 3);
  return out;
}
export function database(inner: StorageEngine, db: number): StorageEngine {
  const key = (k: Uint8Array) => physicalKey(db, k);
  const prefix = Uint8Array.of(db >>> 8, db & 255);
  function keysAfter(after: Uint8Array | null, limit: number, now: number) {
    const rows = inner.keysAfter(after ? key(after) : prefix, limit, now);
    return rows.filter((r) => r[0] === prefix[0] && r[1] === prefix[1]).map((r) => r.subarray(3));
  }
  function visit(now: number, remove: boolean) {
    let n = 0,
      after: Uint8Array | null = null;
    for (;;) {
      const page = keysAfter(after, 1024, now);
      n += page.length;
      if (remove && page.length) inner.del(page.map(key), now);
      if (page.length < 1024) return n;
      after = page.at(-1)!;
    }
  }
  return {
    keysAfter,
    keyspace: (...args) => inner.keyspace(...args),
    dbsize: (now) => visit(now, false),
    flushAll: () => {
      inner.withTransaction(() => visit(Date.now(), true));
    },
    del: (keys, now) => inner.del(keys.map(key), now),
    nextDeadline: () => inner.nextDeadline(),
    deadlines: (until) => inner.deadlines(until),
    libraries: () => inner.libraries(),
    saveLibraries: (sources) => inner.saveLibraries(sources),
    sweepExpired: (t) => inner.sweepExpired(t),
    close: () => inner.close(),
    withTransaction: (fn) => inner.withTransaction(fn),
    typeOf: (k, ...args) => inner.typeOf(key(k), ...args),
    exists: (k, ...args) => inner.exists(key(k), ...args),
    expireSet: (k, ...args) => inner.expireSet(key(k), ...args),
    pttl: (k, ...args) => inner.pttl(key(k), ...args),
    persist: (k, ...args) => inner.persist(key(k), ...args),
    streamGet: (k, ...args) => inner.streamGet(key(k), ...args),
    fieldTime: (k, ...args) => inner.fieldTime(key(k), ...args),
    setFieldTime: (k, ...args) => inner.setFieldTime(key(k), ...args),
    kvGet: (k, ...args) => inner.kvGet(key(k), ...args),
    kvSet: (k, ...args) => inner.kvSet(key(k), ...args),
    incrBy: (k, ...args) => inner.incrBy(key(k), ...args),
    incrByFloat: (k, ...args) => inner.incrByFloat(key(k), ...args),
    append: (k, ...args) => inner.append(key(k), ...args),
    hGet: (k, ...args) => inner.hGet(key(k), ...args),
    hSet: (k, ...args) => inner.hSet(key(k), ...args),
    hDel: (k, ...args) => inner.hDel(key(k), ...args),
    hGetAll: (k, ...args) => inner.hGetAll(key(k), ...args),
    hKeys: (k, ...args) => inner.hKeys(key(k), ...args),
    hVals: (k, ...args) => inner.hVals(key(k), ...args),
    hLen: (k, ...args) => inner.hLen(key(k), ...args),
    hExists: (k, ...args) => inner.hExists(key(k), ...args),
    hIncrBy: (k, ...args) => inner.hIncrBy(key(k), ...args),
    hIncrByFloat: (k, ...args) => inner.hIncrByFloat(key(k), ...args),
    sAdd: (k, ...args) => inner.sAdd(key(k), ...args),
    sRem: (k, ...args) => inner.sRem(key(k), ...args),
    sIsMember: (k, ...args) => inner.sIsMember(key(k), ...args),
    sMembers: (k, ...args) => inner.sMembers(key(k), ...args),
    sCard: (k, ...args) => inner.sCard(key(k), ...args),
    sRandMember: (k, ...args) => inner.sRandMember(key(k), ...args),
    sPop: (k, ...args) => inner.sPop(key(k), ...args),
    lPush: (k, ...args) => inner.lPush(key(k), ...args),
    rPush: (k, ...args) => inner.rPush(key(k), ...args),
    lPop: (k, ...args) => inner.lPop(key(k), ...args),
    rPop: (k, ...args) => inner.rPop(key(k), ...args),
    lRange: (k, ...args) => inner.lRange(key(k), ...args),
    lLen: (k, ...args) => inner.lLen(key(k), ...args),
    lIndex: (k, ...args) => inner.lIndex(key(k), ...args),
    zAdd: (k, ...args) => inner.zAdd(key(k), ...args),
    zIncr: (k, ...args) => inner.zIncr(key(k), ...args),
    zScore: (k, ...args) => inner.zScore(key(k), ...args),
    zCard: (k, ...args) => inner.zCard(key(k), ...args),
    zRem: (k, ...args) => inner.zRem(key(k), ...args),
    zRank: (k, ...args) => inner.zRank(key(k), ...args),
    zRangeByRank: (k, ...args) => inner.zRangeByRank(key(k), ...args),
    zRangeByScore: (k, ...args) => inner.zRangeByScore(key(k), ...args),
  };
}
