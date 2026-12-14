import unittest

from kvstore import Cluster, WriteQuorumNotReached


class PartialWriteTests(unittest.TestCase):
    def test_quorum_error_reports_visible_partial_write(self):
        cluster = Cluster(sloppy=False)
        for node in "abc":
            cluster.add_node(node, node)
        cluster.tick(3)
        cluster.kill("b")
        cluster.kill("c")
        with self.assertRaises(WriteQuorumNotReached) as caught:
            cluster.put("key", "first")
        self.assertEqual((caught.exception.acknowledgments, caught.exception.required), (1, 2))
        partial = cluster.get("key", r=1)
        self.assertEqual(partial.values, ["first"])
        cluster.revive("b")
        cluster.tick(3)
        cluster.put("key", "second", context=partial.context)
        self.assertEqual(cluster.get("key").values, ["second"])
