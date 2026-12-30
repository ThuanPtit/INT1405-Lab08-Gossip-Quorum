"""replica_server.py - run one replica as a standalone TCP process.

Usage: python replica_server.py --id 1 --port 8101 --peers 127.0.0.1:8102,...
"""

from __future__ import annotations

import argparse
import signal
import sys
import time

from replica import ReplicaServer


def parse_peers(text: str) -> list[tuple[str, int]]:
    peers = []
    for part in text.split(","):
        part = part.strip()
        if not part:
            continue
        host, port = part.rsplit(":", 1)
        peers.append((host, int(port)))
    return peers


def main(argv=None) -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")
    parser = argparse.ArgumentParser(description="Lab 08 Replica TCP server")
    parser.add_argument("--id", type=int, required=True)
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--peers", default="")
    parser.add_argument("--gossip-interval", type=float, default=2.0)
    parser.add_argument("--no-gossip", action="store_true")
    args = parser.parse_args(argv)

    peers = parse_peers(args.peers)
    srv = ReplicaServer(args.id, args.host, args.port, peers,
                        gossip_interval=args.gossip_interval, enable_gossip=not args.no_gossip)
    srv.start()
    srv.log(f"Replica server listening on {args.host}:{args.port} | peers={len(peers)} | "
            f"periodic gossip every {args.gossip_interval}s")
    print(f"REPLICA_READY {args.id} {args.port}", flush=True)

    stop = {"flag": False}

    def _handle(_sig, _frame):
        stop["flag"] = True

    signal.signal(signal.SIGINT, _handle)
    signal.signal(signal.SIGTERM, _handle)
    try:
        while not stop["flag"]:
            time.sleep(0.2)
    finally:
        srv.stop()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
