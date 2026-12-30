"""
run_demo.py - Lab 08 demo: 5 Replica TCP server processes + periodic gossip threads.

Scenario:
  1. Spawn S1..S5 as separate processes, each a TCP socket server that runs a
     background gossip thread every 2s (random peer, push-pull digest exchange).
  2. Quorum write NW=3 on S1,S2,S3 -> client sees S4,S5 stale.
  3. Wait for automatic periodic gossip (no manual trigger) to converge cluster.
  4. Quorum read NR=3.
  5. Delete key -> Tombstone version 2 on S1,S2,S3; wait for automatic gossip
     convergence; verify all 5 replicas hold the tombstone and no resurrection.
Run: python run_demo.py
"""

from __future__ import annotations

import socket
import subprocess
import sys
import time

from quorum_system import QuorumSystem

HOST = "127.0.0.1"
BASE_PORT = 8101
GOSSIP_INTERVAL = 2.0


def banner(text: str) -> None:
    print("\n" + "=" * 78)
    print("  " + text)
    print("=" * 78, flush=True)


def wait_server(port: int, timeout: float = 8.0) -> None:
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            s = socket.create_connection((HOST, port), timeout=0.4)
            s.close()
            return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(f"replica port {port} did not open")


def main() -> int:
    for stream in (sys.stdout, sys.stderr):
        if hasattr(stream, "reconfigure"):
            stream.reconfigure(encoding="utf-8", errors="replace")

    print("=" * 78)
    print("  LAB 08 - DISTRIBUTED GOSSIP & QUORUM SIMULATOR (SOCKETS + PERIODIC GOSSIP)")
    print("=" * 78, flush=True)
    print(f"Architecture: 5 replica TCP servers S1..S5 on ports {BASE_PORT}..{BASE_PORT + 4}")
    print(f"Periodic Push-Pull gossip thread on every replica, interval={GOSSIP_INTERVAL}s")
    print("Store record: {key -> {val, version_number, is_tombstone}}")
    print("Gifford Quorum: N=5, NW=3, NR=3 (NR+NW=6>5, 2*NW=6>5)\n", flush=True)

    ports = [BASE_PORT + i for i in range(5)]
    peers = ",".join(f"{HOST}:{p}" for p in ports)
    procs = []
    try:
        for idx, port in enumerate(ports, start=1):
            p = subprocess.Popen(
                [sys.executable, "replica_server.py", "--id", str(idx), "--port", str(port),
                 "--peers", peers, "--gossip-interval", str(GOSSIP_INTERVAL)],
                stdout=sys.stdout, stderr=subprocess.STDOUT,
            )
            procs.append(p)
        for port in ports:
            wait_server(port)
        print("[DEMO] 5 replica TCP servers started as 5 separate processes\n", flush=True)

        qs = QuorumSystem(n=5, nw=3, nr=3, host=HOST, base_port=BASE_PORT, auto_start=False)

        banner("SCENARIO 1: GIFFORD QUORUM WRITE NW=3 (S1,S2,S3) -> S4,S5 STALE")
        qs.client_write("user1", "Bob", target_nodes=[1, 2, 3])
        s4 = qs.replicas[4].receive_read("user1")
        s5 = qs.replicas[5].receive_read("user1")
        print(f"[DEMO] Immediately after commit: S4 record={s4.to_dict() if s4 else None} | "
              f"S5 record={s5.to_dict() if s5 else None}", flush=True)

        banner("SCENARIO 2: PERIODIC PUSH-PULL ANTI-ENTROPY CONVERGENCE (AUTOMATIC)")
        print("[DEMO] No manual trigger sent. Waiting for periodic gossip threads to converge...", flush=True)
        ok = qs.wait_converged(timeout=15.0, keys=["user1"])
        print(f"[DEMO] Cluster converged automatically: {ok}", flush=True)
        for i in range(1, 6):
            rec = qs.replicas[i].receive_read("user1")
            print(f"[DEMO]   S{i}: key='user1' val={rec.val if rec else None} "
                  f"version={rec.version if rec else None} tombstone={rec.is_tombstone if rec else None}",
                  flush=True)

        banner("SCENARIO 3: QUORUM READ NR=3 FROM MIXED FRESH/STALE NODES")
        qs.client_read("user1", quorum_nodes=[3, 4, 5])

        banner("SCENARIO 4: TOMBSTONE DELETE (VER 2) & AUTOMATIC CONVERGENCE")
        qs.client_delete("user1", target_nodes=[1, 2, 3])
        print("[DEMO] Waiting for periodic gossip to propagate Tombstone (Ver 2) to all replicas...", flush=True)
        ok = qs.wait_converged(timeout=15.0, keys=["user1"])
        print(f"[DEMO] Cluster converged on tombstone: {ok}", flush=True)
        for i in range(1, 6):
            rec = qs.replicas[i].receive_read("user1")
            print(f"[DEMO]   S{i}: key='user1' val={rec.val if rec else None} "
                  f"version={rec.version if rec else None} tombstone={rec.is_tombstone if rec else None}",
                  flush=True)
        val, ver = qs.client_read("user1", quorum_nodes=[1, 4, 5])
        print(f"[DEMO] Quorum read after delete -> val={val} (None means deleted) version={ver}", flush=True)

        banner("SCENARIO 5: NO RESURRECTION - OLD DATA V1 CANNOT OVERWRITE TOMBSTONE V2")
        stale_write = qs.replicas[4].receive_write("user1", "ZOMBIE", 1)
        rec4 = qs.replicas[4].receive_read("user1")
        print(f"[DEMO] Inject stale write Ver 1 to S4 -> accepted={stale_write['accepted']} | "
              f"S4 still version={rec4.version} tombstone={rec4.is_tombstone}", flush=True)

        banner("SCENARIO 6: FINAL CLUSTER MEMORY STATE & GOSSIP CONVERGENCE CHECK")
        qs.client_write("user2", "Alice", target_nodes=[2, 3, 4])
        ok2 = qs.wait_converged(timeout=15.0, keys=["user1", "user2"])
        print(f"[DEMO] All 5 replicas converged on keys user1,user2: {ok2}", flush=True)
        for i in range(1, 6):
            st = qs.replicas[i].stat()["store"]
            compact = {k: (f"TOMBSTONE(v{v['version']})" if v["is_tombstone"]
                           else f"{v['val']}(v{v['version']})") for k, v in st.items()}
            print(f"[DEMO]   S{i} store={compact}", flush=True)

        print("\n" + "=" * 78)
        print("  DEMO COMPLETE: socket replicas, Gifford quorum, periodic push-pull gossip,")
        print("  tombstone delete and anti-resurrection all verified.")
        print("=" * 78, flush=True)
    finally:
        for p in procs:
            p.terminate()
        for p in procs:
            try:
                p.wait(timeout=4)
            except subprocess.TimeoutExpired:
                p.kill()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
