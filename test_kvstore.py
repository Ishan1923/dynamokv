import unittest

from kvstore import Cluster


class ClusterTests(unittest.TestCase):
    def test_put_then_get(self):
        cluster = Cluster()
        for number in range(3):
            cluster.add_node(f"node-{number}", f"dc-{number}")
        cluster.tick(15)

        write_context = cluster.put("user:1", "alice")
        result = cluster.get("user:1")

        self.assertEqual(result.values, ["alice"])
        self.assertEqual(result.context, write_context)
        self.assertFalse(result.siblings)
