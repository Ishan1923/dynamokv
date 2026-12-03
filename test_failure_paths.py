import unittest

from kvstore import Cluster, QuorumNotReached


class FailurePathTests(unittest.TestCase):
    def setUp(self):
        self.cluster = Cluster()
        for i in range(4):
            self.cluster.add_node(str(i), str(i))
        self.cluster.tick(15)
        self.key = "cart"
        self.owners = self.cluster.ring.preference_list(self.key, 3)

    def test_strict_quorum_with_two_owners_down(self):
        self.cluster.sloppy = False
        for owner in self.owners[1:]:
            self.cluster.kill(owner)
        with self.assertRaises(QuorumNotReached):
            self.cluster.put(self.key, "milk")
        with self.assertRaises(QuorumNotReached):
            self.cluster.get(self.key)

    def test_handoff_after_recovery(self):
        victim = self.owners[1]
        self.cluster.kill(victim)
        self.cluster.tick(12)
        self.cluster.put(self.key, "milk", w=3)
        standby, = set(self.cluster.nodes) - set(self.owners)
        self.assertIn(self.key, self.cluster.nodes[standby].hints[victim])
        self.cluster.revive(victim)
        self.cluster.tick(12)
        self.assertNotIn(victim, self.cluster.nodes[standby].hints)
        self.assertEqual(self.cluster.nodes[victim].store[self.key][0].value, "milk")

    def test_concurrent_updates_and_merge(self):
        base = self.cluster.put(self.key, "base")
        for owner in self.owners[:2]:
            self.cluster.put(self.key, owner, context=base, coordinator=owner)
        result = self.cluster.get(self.key)
        self.assertCountEqual(result.values, self.owners[:2])
        self.cluster.put(self.key, "merged", context=result.context)
        self.assertEqual(self.cluster.get(self.key).values, ["merged"])

    def test_anti_entropy_restores_missing_copy(self):
        self.cluster.put(self.key, "milk")
        victim = self.cluster.nodes[self.owners[0]]
        expected = victim.store.pop(self.key)
        self.cluster.anti_entropy()
        self.assertEqual(victim.store[self.key], expected)

    def test_removal_streams_to_replacement_owner(self):
        self.cluster.put(self.key, "milk")
        standby, = set(self.cluster.nodes) - set(self.owners)
        self.cluster.remove_node(self.owners[0])
        self.assertEqual(self.cluster.nodes[standby].store[self.key][0].value, "milk")
        self.assertEqual(self.cluster.get(self.key).values, ["milk"])

    def test_sloppy_write_can_be_unreadable_until_handoff(self):
        for owner in self.owners[1:]:
            self.cluster.kill(owner)
        self.cluster.tick(12)
        self.cluster.put(self.key, "milk")
        with self.assertRaises(QuorumNotReached):
            self.cluster.get(self.key)
        for owner in self.owners[1:]:
            self.cluster.revive(owner)
        self.cluster.tick(12)
        self.assertEqual(self.cluster.get(self.key).values, ["milk"])
