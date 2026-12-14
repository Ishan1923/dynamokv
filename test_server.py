import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import contextmanager
from urllib.error import HTTPError
from urllib.request import Request, urlopen


@contextmanager
def running_node(directory):
    with subprocess.Popen([sys.executable, "-m", "kvstore.server", "--port", "0",
                           "--data-dir", directory], stdout=subprocess.PIPE, text=True) as proc:
        try:
            line = proc.stdout.readline()
            if not line.startswith("Listening on "):
                raise RuntimeError("node failed to start")
            yield line.split()[-1] + "/kv/key"
        finally:
            proc.kill()


class ServerTests(unittest.TestCase):
    def test_acknowledged_http_write_survives_kill(self):
        with tempfile.TemporaryDirectory() as directory:
            with running_node(directory) as url:
                with self.assertRaises(HTTPError) as missing:
                    urlopen(url, timeout=5)
                self.assertEqual(missing.exception.code, 404)
                missing.exception.close()
                with urlopen(Request(url, data=b"value", method="PUT"), timeout=5) as reply:
                    version = json.load(reply)["version"]
            with running_node(directory) as url:
                with urlopen(url, timeout=5) as reply:
                    self.assertEqual(json.load(reply), {"value": "value", "version": version})

    def test_value_boundaries_and_json_errors(self):
        with tempfile.TemporaryDirectory() as directory, running_node(directory) as url:
            for value in (b"", "é".encode() * 5120):
                with urlopen(Request(url, data=value, method="PUT"), timeout=5) as response:
                    version = json.load(response)["version"]
                with urlopen(url, timeout=5) as response:
                    self.assertEqual(json.load(response), {"value": value.decode(), "version": version})
            for body, status in [(b"x" * 10241, 413), (b"\xff", 400)]:
                with self.assertRaises(HTTPError) as failure:
                    urlopen(Request(url, data=body, method="PUT"), timeout=5)
                with failure.exception as response:
                    self.assertEqual(response.code, status)
                    self.assertIsInstance(json.load(response)["error"], str)

    def test_delete_missing_key_and_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            with running_node(directory) as url:
                with urlopen(Request(url, method="DELETE"), timeout=5) as reply:
                    first = json.load(reply)["version"]
                with urlopen(Request(url, data=b"value", method="PUT"), timeout=5) as reply:
                    self.assertGreater(json.load(reply)["version"], first)
                with urlopen(Request(url, method="DELETE"), timeout=5) as reply:
                    self.assertGreater(json.load(reply)["version"], first)
            with running_node(directory) as url:
                with self.assertRaises(HTTPError) as missing:
                    urlopen(url, timeout=5)
                self.assertEqual(missing.exception.code, 404)
                missing.exception.close()
