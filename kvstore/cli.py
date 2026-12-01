"""Interactive client and cluster control for demos.

Start a cluster first (python -m kvstore.cluster), then:  python -m kvstore.cli

Commands (R and W default to 2; node defaults to a random coordinator):
  get <key> [r=N] [node=nX]           read; shows every concurrent version
  put <key> <value> [w=N] [node=nX]   write using the context of this session's last read
  add <key> <item> [r=N] [w=N] [node=nX]  add item to the set at key (read-modify-write)
  resolve <key> [r=N] [w=N] [node=nX] apply the set-union policy to siblings and write back
  partition n1 / n2 n3                split the cluster into groups
  heal                                remove the partition
  delay <base_ms> [jitter_ms]         inject node-to-node delay
  inspect <key>                       show each replica's local versions
  quit
"""

from __future__ import annotations

import json
import shlex

import grpc

from .client import KVClient
from .cluster import CLUSTER_FILE, cluster_admin_delay, cluster_admin_inspect, cluster_admin_partition


def _opts(args):
    pos, kw = [], {}
    for a in args:
        if "=" in a and a.split("=", 1)[0] in ("r", "w", "node"):
            k, v = a.split("=", 1)
            kw[k] = v if k == "node" else int(v)
        else:
            pos.append(a)
    return pos, kw


def _clk(c):
    return "{" + ", ".join(f"{k}:{c[k]}" for k in sorted(c)) + "}"


def _dot(v):
    return f"{v.node}#{v.counter}" if v else "?"


def _fmt_versions(vs):
    if not vs:
        return "  (no value)"
    return "\n".join(f"  [{i}] {v.value!r}  event={v.node}#{v.counter}  context={_clk(v.context)}  clock={_clk(v.clock)}" for i, v in enumerate(vs))


def main():
    if not CLUSTER_FILE.exists():
        raise SystemExit("no cluster.json: start a cluster first with `python -m kvstore.cluster`")
    addrs = json.loads(CLUSTER_FILE.read_text())["nodes"]
    c = KVClient(addrs)  # random client id per session
    ctx: dict[str, dict] = {}
    print(f"connected to {addrs}; client_id={c.client_id}. Type 'help'.")
    while True:
        try:
            line = input("kv> ").strip()
        except (EOFError, KeyboardInterrupt):
            break
        if not line:
            continue
        try:
            cmd, *rest = shlex.split(line)
            pos, kw = _opts(rest)
            if cmd in ("quit", "exit"):
                break
            elif cmd == "help":
                print(__doc__)
            elif cmd == "get":
                g = c.get(pos[0], r=kw.get("r", 2), node=kw.get("node"))
                if g.ok:
                    ctx[pos[0]] = g.context
                    tag = f"CONFLICT: {len(g.versions)} concurrent versions" if g.conflict else "ok"
                    print(f"{tag} via {g.node}, {g.replies} replies, {g.latency_ms:.1f} ms\n{_fmt_versions(g.versions)}")
                else:
                    print(f"FAILED via {g.node}: {g.error} ({g.latency_ms:.1f} ms)")
            elif cmd == "put":
                p = c.put(pos[0], pos[1], context=ctx.get(pos[0]), w=kw.get("w", 2), node=kw.get("node"))
                if p.ok:
                    ctx[pos[0]] = p.clock
                print(f"{'ok' if p.ok else 'FAILED: ' + p.error} via {p.node}, acks={p.acks}, version={_dot(p.version)}, {p.latency_ms:.1f} ms")
            elif cmd == "add":
                g, p = c.add(pos[0], pos[1], r=kw.get("r", 2), w=kw.get("w", 2), node=kw.get("node"))
                if p is None:
                    print(f"FAILED read: {g.error}")
                else:
                    print(f"{'ok' if p.ok else 'FAILED: ' + p.error} via {p.node}, acks={p.acks}, version={_dot(p.version)}")
            elif cmd == "resolve":
                g, p, val = c.reconcile(pos[0], r=kw.get("r", 2), w=kw.get("w", 2), node=kw.get("node"))
                if not g.ok:
                    print(f"FAILED read: {g.error}")
                elif p is None:
                    print(f"nothing to resolve: {val!r}")
                else:
                    print(f"resolved {len(g.versions)} versions -> {val!r} ({'ok' if p.ok else 'FAILED: ' + p.error})")
            elif cmd == "partition":
                groups, cur = [], []
                for t in pos:
                    if t == "/":
                        groups.append(cur)
                        cur = []
                    else:
                        cur.append(t)
                groups.append(cur)
                cluster_admin_partition(addrs, groups)
                print(f"partitioned: {' | '.join(' '.join(g) for g in groups)}")
            elif cmd == "heal":
                cluster_admin_partition(addrs, [list(addrs)])
                print("healed")
            elif cmd == "delay":
                base, jit = float(pos[0]), float(pos[1]) if len(pos) > 1 else 0.0
                cluster_admin_delay(addrs, base, jit)
                print(f"delay set to {base} ms + U(0, {jit}) ms")
            elif cmd == "inspect":
                versions, clocks = cluster_admin_inspect(addrs, pos[0], with_clocks=True)
                for nid, vs in versions.items():
                    print(f"{nid} (node clock {_clk(clocks[nid])}):\n{_fmt_versions(vs)}")
            else:
                print("unknown command; type 'help'")
        except (IndexError, ValueError) as e:
            print(f"bad arguments ({e}); type 'help'")
        except grpc.RpcError as e:
            print(f"cluster unreachable ({e.code().name}); is `python -m kvstore.cluster` running?")


if __name__ == "__main__":
    main()
