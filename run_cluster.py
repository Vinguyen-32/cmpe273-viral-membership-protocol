"""
Spawn N gossip nodes locally and watch convergence.

    python run_cluster.py --n 8

Node 0 binds to --base-port and acts as the seed for everyone else.

Author: Vi Thi Tuong Nguyen
Class:  CMPE 273
"""

import argparse
import multiprocessing as mp
import time

from gossip_node import GossipNode, ALIVE


def _node_worker(node_id, host, port, seeds, snapshot_q, stop_event):
    node = GossipNode(node_id, host, port, seeds)
    node.start()
    while not stop_event.is_set():
        time.sleep(0.5)
        try:
            snapshot_q.put_nowait((node_id, time.time(), node.snapshot()))
        except Exception:
            pass
    node.stop()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--n", type=int, default=8)
    parser.add_argument("--base-port", type=int, default=7000)
    parser.add_argument("--watch-seconds", type=int, default=15,
                        help="how long to keep watching after first convergence")
    args = parser.parse_args()

    host = "127.0.0.1"
    base = args.base_port
    seeds = [f"{host}:{base}"]   # node 0 acts as the seed

    procs = []
    snap_q = mp.Queue()
    stop = mp.Event()

    print(f"starting {args.n} nodes on ports {base}..{base + args.n - 1}")
    for i in range(args.n):
        port = base + i
        node_id = f"n{i:02d}"
        s = [] if i == 0 else seeds
        proc = mp.Process(
            target=_node_worker,
            args=(node_id, host, port, s, snap_q, stop),
        )
        proc.start()
        procs.append(proc)
        time.sleep(0.05)   # small stagger to avoid bind contention

    start_time = time.time()
    last_print = 0.0
    converged_at = None
    seen = {f"n{i:02d}": {"alive": 0} for i in range(args.n)}

    try:
        while True:
            try:
                node_id, ts, snap = snap_q.get(timeout=1.0)
            except Exception:
                snap = None

            if snap is not None:
                alive = sum(1 for v in snap["members"].values()
                            if v["status"] == ALIVE)
                seen[node_id] = {"alive": alive, "ts": ts}

            elapsed = time.time() - start_time
            if elapsed - last_print > 1.0:
                last_print = elapsed
                summary = " ".join(
                    f"{k}:{v['alive']}" for k, v in sorted(seen.items())
                )
                print(f"t={elapsed:5.1f}s  {summary}")

            if converged_at is None:
                if all(v["alive"] >= args.n for v in seen.values()):
                    converged_at = elapsed
                    print(
                        f"\n** converged: every node sees all {args.n} peers "
                        f"ALIVE at t={elapsed:.2f}s **\n"
                    )

            if converged_at is not None and elapsed - converged_at > args.watch_seconds:
                break
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        for proc in procs:
            proc.terminate()
        for proc in procs:
            proc.join(timeout=2)


if __name__ == "__main__":
    main()
