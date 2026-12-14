import subprocess
import sys
import tempfile
import unittest

from kvstore.database import Database


class DatabaseTests(unittest.TestCase):
    def test_acknowledged_data_and_hints_survive_process_kill(self):
        writer = """
from kvstore.database import Database
import sys, time
db = Database(sys.argv[1])
v = db.put('key', 'one')
db.save_hint('peer', 'key', v)
print('committed', flush=True)
time.sleep(60)
"""
        with tempfile.TemporaryDirectory() as directory:
            with subprocess.Popen([sys.executable, "-c", writer, directory],
                                  stdout=subprocess.PIPE, text=True) as child:
                try:
                    self.assertEqual(child.stdout.readline().strip(), "committed")
                finally:
                    child.kill()
            db = Database(directory)
            try:
                original, = db.read("key")
                self.assertEqual(original.value, "one")
                self.assertEqual(db.pending_hints(), [("peer", "key")])
                self.assertEqual(db.read("key", "peer"), [original])
                newer = db.put("key", "two")
                self.assertGreater(newer.ts, original.ts)
                db.save_hint("peer", "key", newer)
                db.acknowledge_hint("peer", "key", [original])
                self.assertEqual(db.read("key", "peer"), [newer])
                db.acknowledge_hint("peer", "key", [newer])
                self.assertEqual(db.pending_hints(), [])
            finally:
                db.close()

    def test_oversize_write_preserves_value_and_version(self):
        with tempfile.TemporaryDirectory() as directory:
            db = Database(directory)
            self.addCleanup(db.close)
            original = db.put("key", "é" * 5120)
            with self.assertRaises(ValueError):
                db.put("key", original.value + "x")
            self.assertEqual(db.read("key"), [original])
