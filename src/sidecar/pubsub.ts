/**
 * PubSubHub — single-process in-memory pub/sub (§6.2).
 *
 * Maps channels and glob patterns to the set of subscribed connections. PUBLISH
 * pushes RESP3 push frames (`>`) directly to each matching connection's socket.
 * Multi-process broadcast is explicitly a non-goal.
 */

import { R, type Reply } from "../resp/types";
import type { Connection } from "../connection";

export class PubSubHub {
  #shards = new Map<string, Set<Connection>>();
  #channels = new Map<string, Set<Connection>>();
  #patterns = new Map<string, Set<Connection>>();

  shard(conn: Connection, name: string, on: boolean) {
    if (on) {
      addTo(this.#shards, name, conn);
      conn.shards.add(name);
    } else {
      removeFrom(this.#shards, name, conn);
      conn.shards.delete(name);
    }
  }
  shardNames() {
    return [...this.#shards.keys()];
  }
  shardCount(name: string) {
    return this.#shards.get(name)?.size ?? 0;
  }
  spublish(name: string, data: Uint8Array) {
    const subs = this.#shards.get(name);
    if (!subs) return 0;
    const frame = R.push([R.bulk("smessage"), R.bulk(name), R.bulk(data)]);
    for (const sub of subs) sub.send(frame);
    return subs.size;
  }
  subscribe(conn: Connection, channel: string): number {
    addTo(this.#channels, channel, conn);
    conn.channels.add(channel);
    return conn.subscriptionCount();
  }

  unsubscribe(conn: Connection, channel: string): number {
    removeFrom(this.#channels, channel, conn);
    conn.channels.delete(channel);
    return conn.subscriptionCount();
  }

  psubscribe(conn: Connection, pattern: string): number {
    addTo(this.#patterns, pattern, conn);
    conn.patterns.add(pattern);
    return conn.subscriptionCount();
  }

  punsubscribe(conn: Connection, pattern: string): number {
    removeFrom(this.#patterns, pattern, conn);
    conn.patterns.delete(pattern);
    return conn.subscriptionCount();
  }

  /** Drop a connection from all channels/patterns (on disconnect). */
  drop(conn: Connection): void {
    for (const ch of conn.channels) removeFrom(this.#channels, ch, conn);
    for (const p of conn.patterns) removeFrom(this.#patterns, p, conn);
    for (const name of conn.shards) this.shard(conn, name, false);
    conn.channels.clear();
    conn.patterns.clear();
  }

  /** Deliver a message; returns the number of clients that received it. */
  publish(channel: string, message: Uint8Array): number {
    let n = 0;
    const direct = this.#channels.get(channel);
    if (direct) {
      const frame = R.push([R.bulk("message"), R.bulk(channel), R.bulk(message)]);
      for (const conn of direct) {
        conn.send(frame);
        n++;
      }
    }
    for (const [pattern, conns] of this.#patterns) {
      if (!matchPattern(pattern, channel)) continue;
      const frame = R.push([R.bulk("pmessage"), R.bulk(pattern), R.bulk(channel), R.bulk(message)]);
      for (const conn of conns) {
        conn.send(frame);
        n++;
      }
    }
    return n;
  }

  channelNames(): string[] {
    return [...this.#channels.entries()].filter(([, s]) => s.size > 0).map(([c]) => c);
  }

  numSub(channel: string): number {
    return this.#channels.get(channel)?.size ?? 0;
  }

  /** Count of distinct patterns with at least one subscriber. */
  numPat(): number {
    let n = 0;
    for (const conns of this.#patterns.values()) if (conns.size > 0) n++;
    return n;
  }
}

function addTo(map: Map<string, Set<Connection>>, key: string, conn: Connection): void {
  let s = map.get(key);
  if (!s) {
    s = new Set();
    map.set(key, s);
  }
  s.add(conn);
}

function removeFrom(map: Map<string, Set<Connection>>, key: string, conn: Connection): void {
  const s = map.get(key);
  if (!s) return;
  s.delete(conn);
  if (s.size === 0) map.delete(key);
}

/** Redis-style glob match: `*` `?` `[...]` with `\` escapes. */
export function matchPattern(p: string, s: string): boolean {
  // Retry from the last wildcard only. Enumerating every possible split
  // recursively is exponential for patterns with multiple stars.
  let i = 0,
    j = 0,
    star = -1,
    retry = 0;
  while (j < s.length) {
    const token = p[i];
    if (token === "*") {
      star = ++i;
      retry = j;
      continue;
    }
    const ch = s[j]!;
    let ok = token === "?" || token === ch,
      end = i + 1;
    if (token === "\\" && end < p.length) ok = p[end++] === ch;
    else if (token === "[") {
      let k = end,
        matched = false;
      const neg = p[k] === "^";
      if (neg) k++;
      while (k < p.length && p[k] !== "]") {
        if (p[k] === "\\" && k + 1 < p.length) {
          if (p[++k] === ch) matched = true;
        } else if (p[k + 1] === "-" && k + 2 < p.length && p[k + 2] !== "]") {
          const a = p[k]!,
            b = p[k + 2]!;
          if ((a <= ch && ch <= b) || (b <= ch && ch <= a)) matched = true;
          k += 2;
        } else if (p[k] === ch) matched = true;
        k++;
      }
      if (k < p.length) {
        ok = matched !== neg;
        end = k + 1;
      }
    }
    if (ok) {
      i = end;
      j++;
      continue;
    }
    if (star < 0) return false;
    i = star;
    j = ++retry;
  }
  while (p[i] === "*") i++;
  return i === p.length;
}

export type { Reply };
