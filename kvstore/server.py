"""Serve a durable single-node database over HTTP."""
import argparse
import json
import sqlite3
from http.server import BaseHTTPRequestHandler, HTTPServer
from urllib.parse import unquote, urlsplit

from .config import MAX_VALUE_BYTES
from .database import Database


class Handler(BaseHTTPRequestHandler):
    timeout = 5

    @property
    def storage(self):
        return self.server.db

    def reply(self, status, data):
        body = json.dumps(data).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def key(self):
        path = urlsplit(self.path).path
        if not path.startswith("/kv/") or len(path) == 4:
            self.reply(404, {"error": "expected /kv/<key>"})
            return None
        try:
            return unquote(path[4:], errors="strict")
        except UnicodeError:
            self.reply(400, {"error": "invalid UTF-8 key"})
            return None

    def do_GET(self):
        key = self.key()
        if key is None:
            return
        try:
            versions = self.storage.read(key)
        except (sqlite3.Error, ConnectionError):
            self.reply(503, {"error": "storage unavailable"})
            return
        if not versions or versions[0].value is None:
            self.reply(404, {"error": "key not found"})
            return
        self.reply(200, {"value": versions[0].value, "version": versions[0].ts})

    def do_DELETE(self):
        key = self.key()
        if key is None:
            return
        try:
            version = self.storage.delete(key)
        except (sqlite3.Error, ConnectionError):
            self.reply(503, {"error": "storage unavailable"})
            return
        self.reply(200, {"version": version.ts})

    def do_PUT(self):
        key = self.key()
        if key is None:
            return
        try:
            length = int(self.headers.get("Content-Length", "-1"))
        except ValueError:
            length = -1
        if length < 0:
            self.reply(411, {"error": "Content-Length required"})
            return
        if length > MAX_VALUE_BYTES:
            self.reply(413, {"error": "value exceeds 10KB"})
            return
        raw = self.rfile.read(length)
        if len(raw) != length:
            self.reply(400, {"error": "incomplete body"})
            return
        try:
            version = self.storage.put(key, raw.decode())
        except UnicodeDecodeError:
            self.reply(400, {"error": "expected UTF-8 value"})
            return
        except (sqlite3.Error, ConnectionError):
            self.reply(503, {"error": "storage unavailable"})
            return
        self.reply(200, {"version": version.ts})


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--port", type=int, default=8080)
    args = parser.parse_args()
    with HTTPServer(("127.0.0.1", args.port), Handler) as server:
        server.db = Database(args.data_dir)
        try:
            print(f"Listening on http://127.0.0.1:{server.server_port}", flush=True)
            server.serve_forever()
        finally:
            server.db.close()


if __name__ == "__main__":
    main()
