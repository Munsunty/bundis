import type { Connection } from "../connection";
import { R, type Command, type Reply } from "../resp/types";
import { Errors, toRespError } from "../engine/errors";
import { hashKey } from "./watch";

interface Pending {
  keys: Set<string>;
  retry: (now: number) => Reply | null;
  timer?: ReturnType<typeof setTimeout>;
  timeout: Reply;
  queued: Command[];
  bytes: number;
}

/** FIFO waiters. A blocked socket retains its pipeline, never the SQLite writer. */
export class Waiters {
  private waiting = new Map<Connection, Pending>();
  private changed = new Set<string>();
  private scheduled = false;
  constructor(private resume: (c: Connection, cmd: Command) => void) {}
  get size() {
    return this.waiting.size;
  }
  block(
    conn: Connection,
    keys: Uint8Array[],
    ms: number,
    retry: Pending["retry"],
    timeout: Reply = R.nullReply(),
  ): null {
    if (!Number.isFinite(ms) || ms < 0 || ms > 2147483647) throw Errors.notFloat();
    const p: Pending = { keys: new Set(keys.map(hashKey)), retry, timeout, queued: [], bytes: 0 };
    this.waiting.set(conn, p);
    if (ms > 0) p.timer = setTimeout(() => this.finish(conn, timeout), Math.ceil(ms));
    return null;
  }
  defer(conn: Connection, cmd: Command) {
    const p = this.waiting.get(conn);
    if (!p) return false;
    p.bytes += cmd.args.reduce((sum, a) => sum + a.length + 32, 0);
    if (p.bytes > 8 * 1024 * 1024) {
      this.drop(conn);
      conn.end();
    } else p.queued.push(cmd);
    return true;
  }
  notify(key: Uint8Array) {
    if (!this.waiting.size) return;
    this.changed.add(hashKey(key));
    if (this.scheduled) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      const dirty = this.changed;
      this.changed = new Set();
      for (const [conn, p] of [...this.waiting]) {
        if (this.waiting.get(conn) !== p || ![...p.keys].some((k) => dirty.has(k))) continue;
        let reply;
        try {
          reply = p.retry(Date.now());
        } catch (err) {
          const e = toRespError(err);
          reply = R.error(e.code, e.message);
        }
        if (reply) this.finish(conn, reply);
      }
    });
  }
  unblock(conn: Connection, error: boolean): boolean {
    const p = this.waiting.get(conn);
    if (!p) return false;
    // Drain the resumed pipeline only after the current command/EXEC completes.
    this.waiting.delete(conn);
    clearTimeout(p.timer);
    const reply = error ? R.error("UNBLOCKED", "client unblocked via CLIENT UNBLOCK") : p.timeout;
    conn.send(reply);
    queueMicrotask(() => {
      for (const cmd of p.queued) this.resume(conn, cmd);
    });
    return true;
  }
  private finish(conn: Connection, result: Reply) {
    const p = this.waiting.get(conn);
    if (!p) return;
    this.drop(conn);
    conn.send(result);
    for (const cmd of p.queued) this.resume(conn, cmd);
  }
  drop(conn: Connection) {
    clearTimeout(this.waiting.get(conn)?.timer);
    this.waiting.delete(conn);
  }
  close() {
    for (const c of this.waiting.keys()) this.drop(c);
  }
}
