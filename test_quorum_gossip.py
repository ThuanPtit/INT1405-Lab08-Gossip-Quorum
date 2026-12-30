"""
test_quorum_gossip.py - Automated tests for Lab 08 (socket replicas).
Each test starts 5 ReplicaServer threads with real TCP ports and talks to them
through sockets via QuorumSystem.
"""

import unittest

from quorum_system import QuorumSystem


class TestGossipAndQuorum(unittest.TestCase):
    BASE_PORT = 8211

    def _make(self):
        qs = QuorumSystem(n=5, nw=3, nr=3, base_port=self.BASE_PORT, auto_start=True,
                          gossip_interval=60.0, logger=lambda *a, **k: None)
        self.addCleanup(qs.shutdown)
        return qs

    def test_01_gifford_quorum_conditions(self):
        qs = self._make()
        self.assertEqual(qs.nw, 3)
        with self.assertRaises(ValueError):
            QuorumSystem(n=5, nw=2, nr=2, auto_start=False)
        with self.assertRaises(ValueError):
            QuorumSystem(n=5, nw=2, nr=4, auto_start=False)

    def test_02_quorum_write_and_stale_detection(self):
        qs = self._make()
        success, ver, nodes = qs.client_write("k1", "val1", target_nodes=[1, 2, 3], version=1)
        self.assertTrue(success)
        self.assertEqual(ver, 1)
        self.assertEqual(nodes, [1, 2, 3])
        for nid in [1, 2, 3]:
            rec = qs.replicas[nid].receive_read("k1")
            self.assertIsNotNone(rec)
            self.assertEqual(rec.val, "val1")
            self.assertEqual(rec.version, 1)
        self.assertIsNone(qs.replicas[4].receive_read("k1"))
        self.assertIsNone(qs.replicas[5].receive_read("k1"))

    def test_03_quorum_read_resolves_latest_version(self):
        qs = self._make()
        qs.client_write("k2", "v_latest", target_nodes=[1, 2, 3], version=1)
        val, ver = qs.client_read("k2", quorum_nodes=[3, 4, 5])
        self.assertEqual(val, "v_latest")
        self.assertEqual(ver, 1)

    def test_04_anti_entropy_convergence(self):
        qs = self._make()
        qs.client_write("k3", "v3", target_nodes=[1, 2, 3], version=1)
        self.assertIsNone(qs.replicas[4].receive_read("k3"))
        qs.trigger_gossip_anti_entropy(from_id=2, to_id=4)
        rec = qs.replicas[4].receive_read("k3")
        self.assertIsNotNone(rec)
        self.assertEqual(rec.val, "v3")
        self.assertEqual(rec.version, 1)

    def test_05_tombstone_prevents_resurrection(self):
        qs = self._make()
        qs.client_write("account", "active", target_nodes=[1, 2, 3], version=1)
        qs.trigger_gossip_anti_entropy(from_id=3, to_id=4)
        qs.client_delete("account", target_nodes=[1, 2, 3])
        rec_s4_old = qs.replicas[4].receive_read("account")
        self.assertEqual(rec_s4_old.val, "active")
        self.assertEqual(rec_s4_old.version, 1)
        qs.trigger_gossip_anti_entropy(from_id=3, to_id=4)
        rec_s4_new = qs.replicas[4].receive_read("account")
        self.assertTrue(rec_s4_new.is_tombstone)
        self.assertEqual(rec_s4_new.version, 2)


if __name__ == "__main__":
    unittest.main()
