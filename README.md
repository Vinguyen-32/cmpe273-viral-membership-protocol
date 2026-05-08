# Gossip Membership Protocol

A push-pull gossip protocol with SWIM-style failure detection. CMPE 273 project.

**Author:** Vi Thi Tuong Nguyen

## Files

- `paper.md` — design write-up (model selection, failure detection, complexity analysis)
- `gossip_node.py` — single-file node implementation
- `run_cluster.py` — local multi-process demo

## Requirements

Python 3.9+ (uses `dataclasses`). No external dependencies.

## Run a single node

Start a seed node:

```
python gossip_node.py --id n0 --port 7000
```

In another terminal, start a peer pointing at the seed:

```
python gossip_node.py --id n1 --port 7001 --seeds 127.0.0.1:7000
```

Each node prints alive / suspect / dead counts every 3 seconds.

## Run a cluster locally

```
python run_cluster.py --n 16
```

This spawns 16 node processes on ports 7000..7015. Node 0 is the seed; everyone else bootstraps from it. The script prints per-second convergence status and reports when every node sees every other node as ALIVE.

Median results on my MacBook (M1), 3 trials per N:

| N  | convergence time |
|----|------------------|
| 8  | 1.93 s           |
| 16 | 1.94 s           |
| 32 | 3.75 s           |
| 64 | 5.01 s           |

Small N converges in ~1 round because every non-seed bootstraps from node 0, so node 0 acts as a star hub. By N=32+ this bottleneck kicks in and we see the expected ~log_3(N) round count. See `paper.md` section 4 for the full discussion.

## Failure detection demo

1. Start a cluster: `python run_cluster.py --n 8`
2. In another shell, find one of the child PIDs: `ps -ef | grep gossip_node`
3. Kill it hard: `kill -9 <pid>`
4. Watch the cluster output. Within ~6-8 seconds the killed node moves through SUSPECT and into DEAD on every live peer.

## Design summary

- **Dissemination:** push-pull. Each round, one node picks a random peer and exchanges full member views.
- **Failure detection:** SWIM-style. 1 Hz pings, indirect probing through 3 random relays, 5 second SUSPECT timeout before DEAD.
- **Refutation:** simplified incarnation numbers. A node hearing about its own SUSPECT/DEAD status bumps its incarnation and overwrites with ALIVE; that fresh entry then gossips back out.

## Limitations / future work

- Bootstrap is via a hardcoded seed list (no service discovery).
- JSON serialization (slow). Real systems would use Protobuf or MessagePack.
- Full member list piggybacked on every push-pull message (no compact diffs).
- Incarnation-number self-refutation is simplified vs. the original SWIM paper.
- No encryption, no authentication, no rate limiting.
- Tested only on localhost.
