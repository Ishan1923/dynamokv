import unittest

from kvstore import Cluster


class WriterClockTests(unittest.TestCase):
    def test_same_coordinator_orders_writes_from_stale_context(self):
        cluster = Cluster()
        for node in "abc":
            cluster.add_node(node, node)
        cluster.tick(3)
        base = cluster.put("key", "base", coordinator="a")
        first = cluster.put("key", "first", context=base, coordinator="a")
        second = cluster.put("key", "second", context=base, coordinator="a")
        self.assertGreater(second["a"], first["a"])
        self.assertEqual(cluster.get("key").values, ["second"])
        cluster.put("key", "independent", context=base, coordinator="b")
        self.assertCountEqual(cluster.get("key").values, ["second", "independent"])
