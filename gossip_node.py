"""
Gossip-based membership service with SWIM-style failure detection.

Single-file implementation. Each node runs in its own process and communicates
with peers over UDP. Push-pull dissemination, indirect probing for failure
detection, simplified incarnation-number self-refutation.

Run a single node:
    python gossip_node.py --id n0 --port 7000
    python gossip_node.py --id n1 --port 7001 --seeds 127.0.0.1:7000

Author: Vi Thi Tuong Nguyen
Class:  CMPE 273
"""

import argparse
import json
import random
import socket
import threading
import time
from dataclasses import dataclass, asdict


# Tunables. These match the numbers I used in the paper.
GOSSIP_INTERVAL = 1.0     # seconds between push-pull rounds
PING_INTERVAL = 1.0       # seconds between failure detection probes
PING_TIMEOUT = 0.5        # how long to wait for a direct ack
INDIRECT_K = 3            # number of peers to ask for indirect probe
SUSPECT_TIMEOUT = 5.0     # SUSPECT -> DEAD transition

ALIVE = "alive"
SUSPECT = "suspect"
DEAD = "dead"

# Higher rank wins at the same incarnation. DEAD is final.
STATUS_RANK = {ALIVE: 0, SUSPECT: 1, DEAD: 2}


@dataclass
class Member:
    node_id: str
    addr: str          # "host:port"
    status: str = ALIVE
    incarnation: int = 0
    last_seen: float = 0.0
    suspect_since: float = 0.0


def _now():
    return time.time()


def _parse_addr(s):
    host, port = s.rsplit(":", 1)
    return host, int(port)


class GossipNode:
    """A single gossip node. Spawns three background threads on start()."""

    def __init__(self, node_id, host, port, seeds=None):
        self.node_id = node_id
        self.host = host
        self.port = port
        self.addr = f"{host}:{port}"
        self.incarnation = 0
        self.seeds = list(seeds or [])

        self.lock = threading.RLock()
        self.running = True

        # member table, keyed by node_id
        self.members = {
            node_id: Member(node_id=node_id, addr=self.addr,
                            status=ALIVE, incarnation=0, last_seen=_now())
        }

        # outstanding probe correlations: msg_id -> Event
        # set when an ack with that id arrives
        self.pending = {}

        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self.sock.bind((host, port))

    # --------------------------- lifecycle ---------------------------

    def start(self):
        threading.Thread(target=self._receiver_loop, daemon=True).start()
        threading.Thread(target=self._gossip_loop, daemon=True).start()
        threading.Thread(target=self._fd_loop, daemon=True).start()

    def stop(self):
        self.running = False
        try:
            self.sock.close()
        except Exception:
            pass

    # --------------------------- networking ---------------------------

    def _send(self, addr_str, msg):
        try:
            self.sock.sendto(json.dumps(msg).encode(), _parse_addr(addr_str))
        except Exception:
            # UDP is best-effort, swallow send errors; the gossip loop will
            # try again next round
            pass

    def _receiver_loop(self):
        while self.running:
            try:
                data, _ = self.sock.recvfrom(65535)
            except OSError:
                return
            try:
                msg = json.loads(data.decode())
            except Exception:
                continue
            self._dispatch(msg)

    def _dispatch(self, msg):
        t = msg.get("type")
        if t == "push_pull":
            self._on_push_pull(msg)
        elif t == "push_pull_ack":
            self._on_push_pull_ack(msg)
        elif t == "ping":
            self._on_ping(msg)
        elif t == "ack":
            self._on_ack(msg)
        elif t == "ind_ping":
            self._on_ind_ping(msg)
        elif t == "ind_ack":
            self._on_ind_ack(msg)
        # unknown types are ignored

    def _new_msg_id(self, prefix):
        return f"{prefix}-{self.node_id}-{random.randint(0, 1 << 30)}"

    # --------------------------- gossip (push-pull) ---------------------------

    def _gossip_loop(self):
        while self.running:
            time.sleep(GOSSIP_INTERVAL)
            target_addr = self._pick_gossip_target()
            if target_addr is None:
                continue
            with self.lock:
                view = [asdict(m) for m in self.members.values()]
            self._send(target_addr, {
                "type": "push_pull",
                "from": self.node_id,
                "from_addr": self.addr,
                "members": view,
            })

    def _pick_gossip_target(self):
        with self.lock:
            live_addrs = [m.addr for m in self.members.values()
                          if m.node_id != self.node_id and m.status != DEAD]
        if live_addrs:
            return random.choice(live_addrs)
        # bootstrap path: we don't know any peers yet, fall back to a seed
        seed_options = [s for s in self.seeds if s != self.addr]
        if seed_options:
            return random.choice(seed_options)
        return None

    def _on_push_pull(self, msg):
        sender_id = msg["from"]
        sender_addr = msg["from_addr"]
        with self.lock:
            self._learn_sender(sender_id, sender_addr)
            self._merge(msg["members"])
            view = [asdict(m) for m in self.members.values()]
        self._send(sender_addr, {
            "type": "push_pull_ack",
            "from": self.node_id,
            "from_addr": self.addr,
            "members": view,
        })

    def _on_push_pull_ack(self, msg):
        sender_id = msg["from"]
        sender_addr = msg["from_addr"]
        with self.lock:
            self._learn_sender(sender_id, sender_addr)
            self._merge(msg["members"])

    # --------------------------- failure detection ---------------------------

    def _fd_loop(self):
        while self.running:
            time.sleep(PING_INTERVAL)
            self._sweep_suspects()
            target = self._pick_probe_target()
            if target is None:
                continue
            ok = self._direct_ping(target)
            if not ok:
                ok = self._indirect_probe(target)
            with self.lock:
                if target.node_id not in self.members:
                    continue
                m = self.members[target.node_id]
                if ok:
                    if m.status != DEAD:
                        m.status = ALIVE
                        m.last_seen = _now()
                        m.suspect_since = 0.0
                else:
                    if m.status == ALIVE:
                        m.status = SUSPECT
                        m.suspect_since = _now()

    def _pick_probe_target(self):
        with self.lock:
            cand = [m for m in self.members.values()
                    if m.node_id != self.node_id and m.status != DEAD]
        if not cand:
            return None
        return random.choice(cand)

    def _direct_ping(self, target):
        msg_id = self._new_msg_id("ping")
        ev = threading.Event()
        self.pending[msg_id] = ev
        try:
            self._send(target.addr, {
                "type": "ping",
                "from": self.node_id,
                "from_addr": self.addr,
                "msg_id": msg_id,
            })
            return ev.wait(PING_TIMEOUT)
        finally:
            self.pending.pop(msg_id, None)

    def _indirect_probe(self, target):
        with self.lock:
            relays = [m for m in self.members.values()
                      if m.node_id not in (self.node_id, target.node_id)
                      and m.status == ALIVE]
        if not relays:
            return False
        relays = random.sample(relays, min(INDIRECT_K, len(relays)))

        msg_id = self._new_msg_id("ind")
        ev = threading.Event()
        self.pending[msg_id] = ev
        try:
            for r in relays:
                self._send(r.addr, {
                    "type": "ind_ping",
                    "from": self.node_id,
                    "from_addr": self.addr,
                    "target_addr": target.addr,
                    "msg_id": msg_id,
                })
            # wait a bit longer than a direct ping since this is two hops
            return ev.wait(PING_TIMEOUT * 2)
        finally:
            self.pending.pop(msg_id, None)

    def _sweep_suspects(self):
        with self.lock:
            for m in self.members.values():
                if m.status == SUSPECT and _now() - m.suspect_since > SUSPECT_TIMEOUT:
                    m.status = DEAD

    def _on_ping(self, msg):
        # respond immediately
        self._send(msg["from_addr"], {
            "type": "ack",
            "from": self.node_id,
            "msg_id": msg["msg_id"],
        })

    def _on_ack(self, msg):
        ev = self.pending.get(msg["msg_id"])
        if ev:
            ev.set()

    def _on_ind_ping(self, msg):
        # This node has been asked to probe `target_addr` on behalf of the
        # requester. Use a fresh local correlation id for the inner ping, and
        # if it succeeds, send an ind_ack back to the requester with the
        # *original* msg_id so they can match it.
        target_addr = msg["target_addr"]
        requester_addr = msg["from_addr"]
        forwarded_id = msg["msg_id"]

        local_id = self._new_msg_id("relay")
        ev = threading.Event()
        self.pending[local_id] = ev
        try:
            self._send(target_addr, {
                "type": "ping",
                "from": self.node_id,
                "from_addr": self.addr,
                "msg_id": local_id,
            })
            ok = ev.wait(PING_TIMEOUT)
        finally:
            self.pending.pop(local_id, None)

        if ok:
            self._send(requester_addr, {
                "type": "ind_ack",
                "from": self.node_id,
                "msg_id": forwarded_id,
            })

    def _on_ind_ack(self, msg):
        ev = self.pending.get(msg["msg_id"])
        if ev:
            ev.set()

    # --------------------------- merging ---------------------------

    def _learn_sender(self, sender_id, sender_addr):
        """Always note that the sender just talked to us."""
        if sender_id == self.node_id:
            return
        m = self.members.get(sender_id)
        if m is None:
            self.members[sender_id] = Member(
                node_id=sender_id, addr=sender_addr,
                status=ALIVE, incarnation=0, last_seen=_now()
            )
        else:
            if m.status != DEAD:
                m.status = ALIVE
            m.last_seen = _now()
            m.addr = sender_addr  # in case it ever changed

    def _merge(self, incoming):
        for d in incoming:
            other = Member(**d)

            # Special case: someone is gossiping to us about us.
            if other.node_id == self.node_id:
                self._maybe_refute(other)
                continue

            existing = self.members.get(other.node_id)
            if existing is None:
                self.members[other.node_id] = other
                continue

            # Same node, two opinions. Higher incarnation wins.
            if other.incarnation > existing.incarnation:
                self.members[other.node_id] = other
                continue
            if other.incarnation < existing.incarnation:
                continue
            # Same incarnation: take the more pessimistic status.
            if STATUS_RANK[other.status] > STATUS_RANK[existing.status]:
                existing.status = other.status
                if other.status == SUSPECT and other.suspect_since:
                    existing.suspect_since = other.suspect_since

    def _maybe_refute(self, claim):
        """If someone has us at SUSPECT/DEAD with our current (or higher)
        incarnation, bump our incarnation so the cluster will believe ALIVE."""
        if claim.status == ALIVE:
            return
        if claim.incarnation > self.incarnation or \
                (claim.incarnation == self.incarnation and claim.status != ALIVE):
            self.incarnation = max(self.incarnation, claim.incarnation) + 1
            me = self.members[self.node_id]
            me.incarnation = self.incarnation
            me.status = ALIVE
            me.last_seen = _now()
            me.suspect_since = 0.0

    # --------------------------- inspection ---------------------------

    def snapshot(self):
        with self.lock:
            return {
                "node": self.node_id,
                "addr": self.addr,
                "incarnation": self.incarnation,
                "members": {
                    m.node_id: {
                        "addr": m.addr,
                        "status": m.status,
                        "incarnation": m.incarnation,
                    }
                    for m in self.members.values()
                },
            }


# --------------------------- CLI ---------------------------

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--id", required=True, help="node id (any string)")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--seeds", default="",
                        help="comma-separated host:port list to bootstrap from")
    args = parser.parse_args()

    seeds = [s.strip() for s in args.seeds.split(",") if s.strip()]
    node = GossipNode(args.id, args.host, args.port, seeds)
    node.start()
    print(f"[{args.id}] up on {args.host}:{args.port}; seeds={seeds or 'none'}")

    try:
        while True:
            time.sleep(3)
            snap = node.snapshot()
            counts = {ALIVE: 0, SUSPECT: 0, DEAD: 0}
            for v in snap["members"].values():
                counts[v["status"]] = counts.get(v["status"], 0) + 1
            print(f"[{args.id}] alive={counts[ALIVE]} "
                  f"suspect={counts[SUSPECT]} dead={counts[DEAD]} "
                  f"(incarnation={snap['incarnation']})")
    except KeyboardInterrupt:
        node.stop()


if __name__ == "__main__":
    main()
