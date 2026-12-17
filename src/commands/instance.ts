import type { CommandContext as C } from "../engine/context";
import { Errors } from "../engine/errors";
import { R } from "../resp/types";
import { hashKey as id } from "../sidecar/watch";

import { number, keyword } from "./shared";
export function instance(c: C) {
  switch (c.cmd) {
    case "TIME":
      return R.array([
        R.bulk(String(Math.floor(c.nowMs / 1000))),
        R.bulk(String((c.nowMs % 1000) * 1000)),
      ]);
    case "LASTSAVE":
      return R.int(Math.floor(c.server.started / 1000));
    case "WAIT": {
      const replicas = number(c, 0, 0),
        ms = number(c, 1, 0, 2147483647);
      if (!replicas || c.conn.executing) return R.int(0);
      return c.server.waiters.block(c.conn, [], ms, () => null, R.int(0));
    }
    case "DEBUG":
      return R.error("ERR", "DEBUG command not allowed");
    case "OBJECT": {
      c.requireExactArgc(2);
      const sub = keyword(c, 0, "ENCODING", "REFCOUNT", "IDLETIME", "FREQ");
      const k = c.arg(1),
        type = c.storage.typeOf(k, c.nowMs);
      if (!type) return R.nullReply();
      if (sub === "REFCOUNT") return R.int(1);
      if (sub === "FREQ") return R.error("ERR", "An LFU maxmemory policy is not selected");
      if (sub === "IDLETIME") {
        c.server.trackIdle = true;
        const name = id(c.physical(k));
        const time = c.server.access.get(name) ?? c.nowMs;
        if (!c.server.access.has(name) && c.server.access.size < 16384) c.server.access.set(name, time);
        return R.int(Math.floor((c.nowMs - time) / 1000));
      }
      return R.bulk(
        {
          set: "hashtable",
          hash: "hashtable",
          string: "raw",
          list: "quicklist",
          zset: "skiplist",
          stream: "stream",
        }[type],
      );
    }
    default:
      throw Errors.syntax();
  }
}
