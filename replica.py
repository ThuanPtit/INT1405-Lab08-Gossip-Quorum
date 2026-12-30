"""
replica.py - Replica Node for Lab 08: Distributed Gossip & Quorum Simulator.

Each ReplicaNode is an independent TCP socket server process/thread.
Store structure per key: {value, version_number, is_tombstone}.

Features:
  * TCP JSON-line RPC: WRITE, DELETE, READ, DIGEST, STAT
  * GOSSIP_SYNC / GOSSIP_PUSH for Push-Pull Anti-Entropy between replicas
  * Periodic background gossip thread: every GOSSIP_INTERVAL seconds each replica
    picks a random live peer and performs a push-pull digest exchange.
"""

from __future__ import annotations

import json
import random
import socket
import threading
import time
from typing import Dict, Optional, Tuple


class Record:
    def __init__(self, key: str, val: Optional[str], version: int, is_tombstone: bool = False):
        self.key = key
        self.val = val
        self.version = version
        self.is_tombstone = is_tombstone
        self.timestamp = time.time()

    def to_dict(self):
        return {
            "key": self.key, "val": self.val, "version": self.version,
            "is_tombstone": self.is_tombstone, "timestamp": self.timestamp,
        }

    @classmethod
    def from_dict(cls, d: dict) -> "Record":
        r = cls(d["key"], d.get("val"), d["version"], bool(d.get("is_tombstone", False)))
        r.timestamp = d.get("timestamp", time.time())
        return r


class ReplicaNode:
    """In-memory state + anti-entropy logic for one replica (S1..S5)."""

    def __init__(self, node_id: int):
        self.node_id = node_id
        self.name = f"S{node_id}"
        self.store: Dict[str, Record] = {}
        self.lock = threading.RLock()

    # --- quorum write/delete/read -------------------------------------- #
    def receive_write(self, key: str, val: str, version: int) -> dict:
        with self.lock:
            curr = self.store.get(key)
            if curr is None or version >= curr.version:
                self.store[key] = Record(key, val, version, is_tombstone=False)
                return {"status": "ACK", "node": self.name, "version": version, "accepted": True}
            return {"status": "NACK", "node": self.name, "version": curr.version, "accepted": False}

    def receive_delete_tombstone(self, key: str, version: int) -> dict:
        with self.lock:
            curr = self.store.get(key)
            if curr is None or version >= curr.version:
                self.store[key] = Record(key, None, version, is_tombstone=True)
                return {"status": "ACK", "node": self.name, "version": version, "accepted": True}
            return {"status": "NACK", "node": self.name, "version": curr.version, "accepted": False}

    def receive_read(self, key: str) -> Optional[Record]:
        with self.lock:
            return self.store.get(key)

    def get_digest(self) -> Dict[str, Tuple[int, bool]]:
        with self.lock:
            return {k: (rec.version, rec.is_tombstone) for k, rec in self.store.items()}

    def export_entry(self, key: str) -> Optional[dict]:
        with self.lock:
            rec = self.store.get(key)
            return rec.to_dict() if rec else None

    def apply_remote_entry(self, entry: dict) -> bool:
        """Apply an entry from gossip if its version is newer. Never resurrects deleted keys."""
        with self.lock:
            key = entry["key"]
            curr = self.store.get(key)
            if curr is None or entry["version"] > curr.version:
                self.store[key] = Record.from_dict(entry)
                return True
            return False


# --------------------------------------------------------------------------- #
#  Socket helpers
# --------------------------------------------------------------------------- #

def rpc_call(host: str, port: int, payload: dict, timeout: float = 3.0) -> Optional[dict]:
    try:
        with socket.create_connection((host, port), timeout=timeout) as s:
            s.sendall((json.dumps(payload) + "\n").encode("utf-8"))
            data = b""
            while not data.endswith(b"\n"):
                chunk = s.recv(65536)
                if not chunk:
                    break
                data += chunk
            return json.loads(data.decode("utf-8")) if data else None
    except OSError:
        return None


class ReplicaServer:
    """One replica as a TCP server + periodic gossip thread."""

    def __init__(self, node_id: int, host: str, port: int, peers: list[tuple[str, int]],
                 gossip_interval: float = 2.0, logger=print, enable_gossip: bool = True):
        self.node = ReplicaNode(node_id)
        self.node_id = node_id
        self.name = self.node.name
        self.host = host
        self.port = port
        self.peers = [(str(h), int(p)) for h, p in peers if int(p) != port]
        self.gossip_interval = gossip_interval
        self.logger = logger
        self.running = True
        self._listener: Optional[socket.socket] = None
        self._gossip_enabled = enable_gossip

    def log(self, msg: str) -> None:
        self.logger(f"[{self.name}] {msg}", flush=True)

    # --- lifecycle ---------------------------------------------------- #
    def start(self) -> None:
        self._listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._listener.bind((self.host, self.port))
        self._listener.listen(16)
        self._listener.settimeout(0.5)
        threading.Thread(target=self._accept_loop, daemon=True).start()
        if self._gossip_enabled:
            threading.Thread(target=self._gossip_loop, daemon=True).start()

    def stop(self) -> None:
        self.running = False
        if self._listener:
            try:
                self._listener.close()
            except OSError:
                pass

    def _accept_loop(self) -> None:
        while self.running:
            try:
                conn, _ = self._listener.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            threading.Thread(target=self._handle_conn, args=(conn,), daemon=True).start()

    def _handle_conn(self, conn: socket.socket) -> None:
        try:
            reader = conn.makefile("r", encoding="utf-8")
            for line in reader:
                line = line.strip()
                if not line:
                    continue
                try:
                    req = json.loads(line)
                    resp = self._dispatch(req)
                except Exception as exc:
                    resp = {"status": "ERROR", "message": str(exc)}
                conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
        except (ConnectionError, OSError):
            pass
        finally:
            conn.close()

    def _dispatch(self, req: dict) -> dict:
        op = req.get("op")
        if op == "WRITE":
            res = self.node.receive_write(req["key"], req["val"], int(req["version"]))
            self.log(f"WRITE key='{req['key']}' ver={req['version']} -> {res['status']}")
            return res
        if op == "DELETE":
            res = self.node.receive_delete_tombstone(req["key"], int(req["version"]))
            self.log(f"DELETE(tombstone) key='{req['key']}' ver={req['version']} -> {res['status']}")
            return res
        if op == "READ":
            rec = self.node.receive_read(req["key"])
            return {"status": "OK", "record": rec.to_dict() if rec else None}
        if op == "DIGEST":
            d = self.node.get_digest()
            return {"status": "OK", "node": self.name,
                    "digest": {k: [v[0], v[1]] for k, v in d.items()}}
        if op == "GOSSIP_SYNC":
            return self._on_gossip_sync(req)
        if op == "GOSSIP_PUSH":
            applied = []
            for entry in req.get("entries", []):
                if self.node.apply_remote_entry(entry):
                    applied.append(entry)
                    self._log_update(entry, from_node=req.get("sender", "?"))
            return {"status": "OK", "applied": len(applied)}
        if op == "GOSSIP_TRIGGER":
            peer = req.get("peer")
            changes = self.gossip_with((peer[0], int(peer[1])))
            return {"status": "OK", "changes": changes}
        if op == "GOSSIP_TRIGGER_PAIR":
            changes = self.gossip_with((req["peer_host"], int(req["peer_port"])))
            return {"status": "OK", "changes": changes}
        if op == "STAT":
            with self.node.lock:
                return {"status": "OK", "node": self.name, "port": self.port,
                        "store": {k: r.to_dict() for k, r in self.node.store.items()}}
        if op == "PING":
            return {"status": "OK", "node": self.name}
        return {"status": "ERROR", "message": f"unknown op {op}"}

    # --- gossip ------------------------------------------------------- #
    def _log_update(self, entry: dict, from_node: str) -> None:
        if entry.get("is_tombstone"):
            self.log(f"Memory State Updated -> key='{entry['key']}' [TOMBSTONE] "
                     f"(Ver {entry['version']}) from {from_node}")
        else:
            self.log(f"Memory State Updated -> key='{entry['key']}' val='{entry.get('val')}' "
                     f"(Ver {entry['version']}) from {from_node}")

    def _on_gossip_sync(self, req: dict) -> dict:
        """Peer side of push-pull: compare digests, return entries to pull + keys to push."""
        sender = req.get("sender", "?")
        sender_digest = {k: (int(v[0]), bool(v[1])) for k, v in req.get("digest", {}).items()}
        entries_to_sender = []
        keys_sender_must_push = []
        my_keys = set(self.node.store.keys()) | set(sender_digest.keys())
        for k in my_keys:
            my_rec = self.node.store.get(k)
            my_ver = my_rec.version if my_rec else -1
            their_ver = sender_digest[k][0] if k in sender_digest else -1
            if my_ver > their_ver and my_rec is not None:
                entries_to_sender.append(my_rec.to_dict())
            elif their_ver > my_ver:
                keys_sender_must_push.append(k)
        self.log(f"GOSSIP [{sender} <-> {self.name}] push-pull digest exchange | "
                 f"sent={len(entries_to_sender)} requested={len(keys_sender_must_push)}")
        return {"status": "OK", "node": self.name,
                "entries": entries_to_sender, "need": keys_sender_must_push}

    def _pick_peer(self) -> Optional[tuple[str, int]]:
        alive = [p for p in self.peers if p[1] != self.port]
        if not alive:
            return None
        return random.choice(alive)

    def gossip_with(self, peer_addr: tuple[str, int]) -> list[dict]:
        """Initiator side: push own newer entries + pull peer's newer entries."""
        host, port = peer_addr
        digest = {k: [v[0], v[1]] for k, v in self.node.get_digest().items()}
        self.log(f"GOSSIP initiates Push-Pull Anti-Entropy with {host}:{port}")
        resp = rpc_call(host, port, {"op": "GOSSIP_SYNC", "sender": self.name, "digest": digest})
        if not resp or resp.get("status") != "OK":
            return []
        changes = []
        # Pull entries where peer is newer
        for entry in resp.get("entries", []):
            if self.node.apply_remote_entry(entry):
                self._log_update(entry, from_node=resp.get("node", "?"))
                changes.append({"direction": "PULL", "to": self.name, "entry": entry})
        # Push entries where self is newer
        push_entries = []
        for key in resp.get("need", []):
            rec = self.node.export_entry(key)
            if rec:
                push_entries.append(rec)
        if push_entries:
            rpc_call(host, port, {"op": "GOSSIP_PUSH", "sender": self.name, "entries": push_entries})
            for entry in push_entries:
                changes.append({"direction": "PUSH", "from": self.name, "entry": entry})
        return changes

    def _gossip_loop(self) -> None:
        while self.running:
            time.sleep(self.gossip_interval)
            if not self.running:
                break
            peer = self._pick_peer()
            if peer is not None:
                try:
                    self.gossip_with(peer)
                except Exception as exc:  # keep periodic loop alive
                    self.log(f"GOSSIP error with {peer}: {exc}")
