"""
quorum_system.py - Distributed Quorum (Gifford) + Gossip client over sockets.

The coordinator talks to 5 replica TCP servers (S1..S5) through real sockets.
By default it can start those replicas itself (ReplicaServer threads, each with
its own TCP port and periodic gossip thread); run_demo.py instead spawns 5
separate server processes and connects with auto_start=False.
"""

from __future__ import annotations

import random
import socket
from typing import Dict, List, Optional, Tuple

from replica import Record, ReplicaServer, rpc_call


def _free_port() -> int:
    s = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()
    return port


class ReplicaProxy:
    """Thin RPC client bound to one replica TCP server."""

    def __init__(self, node_id: int, host: str, port: int):
        self.node_id = node_id
        self.name = f"S{node_id}"
        self.host = host
        self.port = port

    def _call(self, payload: dict) -> dict:
        resp = rpc_call(self.host, self.port, payload, timeout=4.0)
        if resp is None:
            raise ConnectionError(f"{self.name} ({self.host}:{self.port}) unreachable")
        return resp

    def receive_write(self, key: str, val: str, version: int) -> dict:
        return self._call({"op": "WRITE", "key": key, "val": val, "version": version})

    def receive_delete_tombstone(self, key: str, version: int) -> dict:
        return self._call({"op": "DELETE", "key": key, "version": version})

    def receive_read(self, key: str) -> Optional[Record]:
        rec = self._call({"op": "READ", "key": key}).get("record")
        return Record.from_dict(rec) if rec else None

    def digest(self) -> dict:
        return self._call({"op": "DIGEST"})["digest"]

    def stat(self) -> dict:
        return self._call({"op": "STAT"})


class QuorumSystem:
    def __init__(self, n: int = 5, nw: int = 3, nr: int = 3, host: str = "127.0.0.1",
                 base_port: Optional[int] = None, auto_start: bool = True,
                 gossip_interval: float = 60.0, logger=print):
        self.n = n
        self.nw = nw
        self.nr = nr
        self.host = host
        self.logger = logger
        self.key_versions: Dict[str, int] = {}

        # Gifford quorum conditions
        if not (self.nr + self.nw > self.n and 2 * self.nw > self.n):
            raise ValueError("Vi phạm điều kiện Quorum Gifford! Yêu cầu NR + NW > N và 2*NW > N.")

        if base_port is None:
            base_port = 8100
        self.ports = [base_port + i for i in range(n)]

        self.servers: List[ReplicaServer] = []
        self.replicas: Dict[int, ReplicaProxy] = {}
        peers = [(host, p) for p in self.ports]

        for i in range(1, n + 1):
            if auto_start:
                srv = ReplicaServer(i, host, self.ports[i - 1], peers,
                                    gossip_interval=gossip_interval, logger=logger)
                srv.start()
                self.servers.append(srv)
            self.replicas[i] = ReplicaProxy(i, host, self.ports[i - 1])

    def shutdown(self) -> None:
        for srv in self.servers:
            srv.stop()

    def log(self, line: str) -> None:
        self.logger(line, flush=True)

    def get_next_version(self, key: str) -> int:
        new_ver = self.key_versions.get(key, 0) + 1
        self.key_versions[key] = new_ver
        return new_ver

    # ------------------------------------------------------------------ #
    #  Gifford Quorum operations over sockets
    # ------------------------------------------------------------------ #
    def client_write(self, key: str, val: str, target_nodes: Optional[List[int]] = None,
                     version: Optional[int] = None) -> Tuple[bool, int, List[int]]:
        if version is None:
            version = self.get_next_version(key)
        else:
            self.key_versions[key] = max(self.key_versions.get(key, 0), version)
        if target_nodes is None:
            target_nodes = list(range(1, self.nw + 1))

        self.log(f"[CLIENT] Write key='{key}' val='{val}' (NW={self.nw}) -> nodes {target_nodes}")
        ack_logs = []
        committed = []
        for nid in target_nodes:
            res = self.replicas[nid].receive_write(key, val, version)
            if res["accepted"]:
                ack_logs.append(f"[S{nid}] Write ACK Ver {version}")
                committed.append(nid)
        self.log(" | ".join(ack_logs))
        if len(committed) < self.nw:
            self.log(f"[SYSTEM] Write FAILED: only {len(committed)}/{self.nw} ACK")
            return False, version, committed
        stale = [f"S{i}" for i in range(1, self.n + 1) if i not in committed]
        self.log(f"[SYSTEM] Write Committed (NW={self.nw}). {' and '.join(stale)} are stale (Ver {version - 1}).")
        return True, version, committed

    def client_delete(self, key: str, target_nodes: Optional[List[int]] = None) -> Tuple[bool, int, List[int]]:
        version = self.get_next_version(key)
        if target_nodes is None:
            target_nodes = list(range(1, self.nw + 1))
        self.log(f"[CLIENT] Delete key='{key}' -> Written as Tombstone (Ver {version}) -> nodes {target_nodes}")
        committed = []
        for nid in target_nodes:
            res = self.replicas[nid].receive_delete_tombstone(key, version)
            if res["accepted"]:
                committed.append(nid)
        return len(committed) >= self.nw, version, committed

    def client_read(self, key: str, quorum_nodes: Optional[List[int]] = None) -> Tuple[Optional[str], int]:
        if quorum_nodes is None:
            quorum_nodes = sorted(random.sample(list(range(1, self.n + 1)), self.nr))
        nodes_str = ", ".join(f"S{nid}" for nid in quorum_nodes)
        self.log(f"[CLIENT] Reading key='{key}' from Quorum (NR={self.nr}) nodes: [{nodes_str}]...")
        highest: Optional[Record] = None
        for nid in quorum_nodes:
            rec = self.replicas[nid].receive_read(key)
            if rec is not None and (highest is None or rec.version > highest.version):
                highest = rec
        if highest is None or highest.is_tombstone:
            self.log(f"[SYSTEM] Key '{key}' not found or is Tombstone (Deleted).")
            return None, (highest.version if highest else 0)
        self.log(f"[SYSTEM] Quorum Read Resolved -> key='{key}' val='{highest.val}' (Ver {highest.version})")
        return highest.val, highest.version

    def trigger_gossip_anti_entropy(self, from_id: int, to_id: int) -> dict:
        """Ask replica from_id to run one Push-Pull exchange with replica to_id over socket."""
        self.log(f"[GOSSIP] Trigger S{from_id} -> S{to_id} Push-Pull Anti-Entropy")
        proxy = self.replicas[from_id]
        resp = proxy._call({"op": "GOSSIP_TRIGGER",
                            "peer": [self.host, self.replicas[to_id].port]})
        return resp

    def wait_converged(self, timeout: float = 12.0, poll: float = 0.25,
                       keys: Optional[List[str]] = None) -> bool:
        """Poll replicas via socket until all have identical digests (or timeout)."""
        import time
        deadline = time.time() + timeout
        target_nodes = keys
        while time.time() < deadline:
            try:
                stats = [self.replicas[i].stat()["store"] for i in range(1, self.n + 1)]
                if keys is not None:
                    rows = [tuple((s.get(k) or {}).get("version", -1) for k in keys) for s in stats]
                    if len(set(rows)) == 1:
                        return True
                else:
                    sigs = [tuple(sorted((k, r["version"], r["is_tombstone"]) for k, r in s.items()))
                            for s in stats]
                    if len(set(sigs)) == 1:
                        return True
            except ConnectionError:
                pass
            time.sleep(poll)
        return False
