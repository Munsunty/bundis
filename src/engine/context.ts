/**
 * CommandContext — everything a command handler needs, plus arg helpers.
 *
 * Handlers receive a single context: the connection, the storage engine, the
 * pub/sub hub, the server registry, and the parsed argument bytes. The helpers
 * centralize the (binary-safe) byte↔string/number conversions and arity checks
 * so each handler stays focused on semantics.
 */

import { physicalKey } from "../storage/databases";
import type { Connection } from "../connection";
import type { StorageEngine } from "../storage/types";
import type { PubSubHub } from "../sidecar/pubsub";
import type { WatchRegistry } from "../sidecar/watch";
import type { ServerConfig } from "../config";
import type { Maintenance } from "../sidecar/maintenance";
import { Errors, NotIntegerError } from "./errors";

export interface ServerContext {
  readonly storage: StorageEngine;
  readonly databases: StorageEngine[];
  readonly waiters: import("../sidecar/waiters").Waiters;
  trackIdle: boolean;
  readonly access: Map<string, number>;
  readonly started: number;
  readonly clients: Set<Connection>;
  readonly port: number;
  nextFieldExpiry: number;
  readonly hub: PubSubHub;
  readonly watch: WatchRegistry;
  readonly config: ServerConfig;
  /** Worker-mode maintenance controller, or null when maintenance is off. */
  readonly maintenance?: Maintenance | null;
}

const decoder = new TextDecoder();

export class CommandContext {
  constructor(
    readonly conn: Connection,
    readonly server: ServerContext,
    /** All tokens including the command name (args[0]). */
    readonly args: Uint8Array[],
    /** Captured once per command so all sub-operations agree on "now". */
    readonly nowMs: number,
  ) {}

  get storage(): StorageEngine {
    return this.server.databases[this.conn.db]!;
  }

  physical(key: Uint8Array) {
    return this.server.databases.length === 1 ? key : physicalKey(this.conn.db, key);
  }

  get cmd(): string {
    return decoder.decode(this.args[0]).toUpperCase();
  }

  /** Number of arguments excluding the command name. */
  get argc(): number {
    return this.args.length - 1;
  }

  /** Raw bytes of argument `i` (0-based, excluding command name). */
  arg(i: number): Uint8Array {
    const v = this.args[i + 1];
    if (v === undefined) throw Errors.wrongArgs(this.cmd);
    return v;
  }

  /** Optional raw bytes of argument `i`, or undefined if absent. */
  argOpt(i: number): Uint8Array | undefined {
    return this.args[i + 1];
  }

  /** UTF-8 string of argument `i`. */
  str(i: number): string {
    return decoder.decode(this.arg(i));
  }

  /** Upper-cased ASCII of argument `i` (for option keywords). */
  upper(i: number): string {
    return this.str(i).toUpperCase();
  }

  /** Base-10 bigint of argument `i`; throws ERR not-integer on bad input. */
  int(i: number): bigint {
    const s = this.str(i);
    if (s.length > 20 || !/^(?:0|-?[1-9]\d*)$/.test(s)) throw new NotIntegerError();
    const n = BigInt(s);
    if (BigInt.asIntN(64, n) !== n) throw new NotIntegerError();
    return n;
  }

  /** Finite float of argument `i`; throws ERR not-float on bad input. */
  float(i: number): number {
    const s = this.str(i).trim();
    const n = Number(s);
    if (s.length === 0 || !Number.isFinite(n)) throw Errors.notFloat();
    return n;
  }

  /** Run a nonblocking attempt, registering the socket only on an empty result. */
  wait(
    keys: Uint8Array[],
    ms: number | undefined,
    attempt: (now: number) => import("../resp/types").Reply | null,
  ) {
    const ready = attempt(this.nowMs);
    if (ready) return ready;
    if (ms === undefined || this.conn.executing) return { t: "null" } as const;
    return this.server.waiters.block(
      this.conn,
      keys.map((k) => this.physical(k)),
      ms,
      attempt,
    );
  }

  /** Require at least `n` arguments (excluding command name). */
  requireArgc(n: number): void {
    if (this.argc < n) throw Errors.wrongArgs(this.cmd);
  }

  /** Require exactly `n` arguments (excluding command name). */
  requireExactArgc(n: number): void {
    if (this.argc !== n) throw Errors.wrongArgs(this.cmd);
  }
}
