import http.client
import json
import subprocess
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

from kvstore.database import Database


class Link(BaseHTTPRequestHandler):
    """Route replica traffic and selectively disconnect links in both directions."""
    def forward(self):
        src = self.headers["X-Dynamo-Node"]
        if src in self.server.isolated or self.server.name in self.server.isolated:
            self.send_error(503)
            return
        conn = http.client.HTTPConnection("127.0.0.1", self.server.destination, timeout=2)
        try:
            body = self.rfile.read(int(self.headers.get("Content-Length", 0)))
            conn.request(self.command, self.path, body, dict(self.headers))
            response = conn.getresponse()
            self.send_response(response.status)
            self.end_headers()
            self.wfile.write(response.read())
        except OSError:
            self.send_error(503)
        finally:
            conn.close()

    do_GET = do_PUT = do_DELETE = forward

    def log_message(self, *args):
        pass


class ClusterProcessTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.nodes = {}
        self.links = {}
        self.isolated = set()
        for name in "abc":
            link = ThreadingHTTPServer(("127.0.0.1", 0), Link)
            self.links[name] = link
            link.name = name
            link.isolated = self.isolated
            self.addCleanup(link.server_close)
            threading.Thread(target=link.serve_forever, daemon=True).start()
            self.addCleanup(link.shutdown)
        self.config = self.root / "members.json"
        self.config.write_text(json.dumps({n: s.server_address for n, s in self.links.items()}))
        for name in self.links:
            self.start(name)

    def start(self, name):
        proc = subprocess.Popen([sys.executable, "-m", "kvstore.replicated",
                                 "--members", str(self.config), "--node", name,
                                 "--data-dir", str(self.root / name), "--port", "0"],
                                stdout=subprocess.PIPE, text=True)
        self.addCleanup(self.stop, proc)
        self.nodes[name] = proc
        self.links[name].destination = int(proc.stdout.readline().split()[-1])

    @staticmethod
    def stop(proc):
        proc.kill()
        proc.wait(timeout=5)
        proc.stdout.close()

    def request(self, name, value=None, method=None):
        conn = http.client.HTTPConnection("127.0.0.1", self.links[name].destination, timeout=5)
        try:
            conn.request(method or ("GET" if value is None else "PUT"), "/kv/example", value)
            response = conn.getresponse()
            body = response.read()
            return response.status, json.loads(body) if response.getheader("Content-Type") == "application/json" else body
        finally:
            conn.close()

    def test_quorum_restart_partition_and_repair(self):
        status, first = self.request("a", "first")
        self.assertEqual(status, 200)
        self.assertEqual(self.request("b"), (200, dict(first, value="first")))
        self.stop(self.nodes["c"])
        status, second = self.request("b", "second")
        self.assertEqual(status, 200)
        self.start("c")
        self.assertEqual(self.request("c"), (200, dict(second, value="second")))
        self.isolated.add("c")
        self.assertEqual(self.request("c", "minority")[0], 503)
        self.assertEqual(self.request("c")[0], 503)
        status, third = self.request("a", "majority")
        self.assertEqual(status, 200)
        self.isolated.clear()
        self.assertEqual(self.request("c"), (200, dict(third, value="majority")))
        db = Database(self.root / "c")
        try:
            self.assertEqual(db.read("example")[0].value, "majority")
        finally:
            db.close()

    def test_simultaneous_coordinators_converge(self):
        with ThreadPoolExecutor(3) as pool:
            replies = list(pool.map(lambda n: self.request(n, n), "abc"))
        self.assertEqual([s for s, _ in replies], [200] * 3)
        tags = [body["version"] for _, body in replies]
        self.assertEqual(len(set(tags)), 3)
        winner = "abc"[tags.index(max(tags))]
        for name in "abc":
            self.assertEqual(self.request(name), (200, {"value": winner, "version": max(tags)}))

    def test_deleted_value_stays_deleted_after_stale_replica_restarts(self):
        self.assertEqual(self.request("a", "old")[0], 200)
        self.stop(self.nodes["c"])
        status, deleted = self.request("b", method="DELETE")
        self.assertEqual(status, 200)
        self.start("c")
        self.assertEqual(self.request("c")[0], 404)
        db = Database(self.root / "c")
        self.addCleanup(db.close)
        marker, = db.read("example")
        self.assertIsNone(marker.value)
        self.assertEqual(marker.ts, deleted["version"])
        status, recreated = self.request("a", "")
        self.assertEqual(status, 200)
        self.assertGreater(recreated["version"], marker.ts)
        self.assertEqual(self.request("c"), (200, dict(recreated, value="")))

    def test_minority_cannot_acknowledge_delete(self):
        self.assertEqual(self.request("a", "original")[0], 200)
        self.isolated.add("c")
        self.assertEqual(self.request("c", method="DELETE")[0], 503)
        self.assertEqual(self.request("b")[1]["value"], "original")
