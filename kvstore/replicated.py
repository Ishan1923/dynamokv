"""Static-membership, majority-replicated durable key/value service."""
import argparse
import http.client
import json
import threading
from http.server import ThreadingHTTPServer
from urllib.parse import quote, unquote, urlsplit

from .config import MAX_VALUE_BYTES
from .database import Database
from .server import Handler
from .vector_clock import Version


def versioned(value, tag):
    return Version((("cluster", tag),), value, tag)


class Replicas:
    def __init__(self, server, db):
        self.server = server
        self.db = db

    def exchange(self, key, version=None):
        replies = []
        path = "/replica/" + quote(key, safe="")
        for name, (host, port) in self.server.members.items():
            if name == self.server.name:
                if version is not None:
                    self.db.apply_replica(key, version)
                data = self.db.read(key)
                replies.append(data[0] if data else None)
                continue
            conn = http.client.HTTPConnection(host, port, timeout=self.server.peer_timeout)
            try:
                headers = {"X-Dynamo-Node": self.server.name}
                if version is None:
                    conn.request("GET", path, headers=headers)
                else:
                    headers["X-Dynamo-Version"] = str(version.ts)
                    if version.value is None:
                        conn.request("DELETE", path, headers=headers)
                    else:
                        conn.request("PUT", path, version.value.encode(), headers)
                response = conn.getresponse()
                body = response.read()
                if response.status == 200:
                    payload = json.loads(body)
                    replies.append(versioned(*payload) if payload else None)
            except (OSError, http.client.HTTPException):
                pass
            finally:
                conn.close()
        if len(replies) <= len(self.server.members) // 2:
            raise ConnectionError("replica majority unavailable")
        return replies

    def latest(self, key):
        return max((v for v in self.exchange(key) if v), key=lambda v: v.ts, default=None)

    def read(self, key):
        latest = self.latest(key)
        if latest is None:
            return []
        self.exchange(key, latest)
        return [latest]

    def put(self, key, value):
        return self._write(key, value)

    def delete(self, key):
        return self._write(key, None)

    def _write(self, key, value):
        with self.server.writer_lock:
            latest = self.latest(key)
            size = len(self.server.members)
            epoch = latest.ts // size + 1 if latest else 1
            tag = epoch * size + self.server.rank
            version = versioned(value, tag)
            # Reserve this tag durably even if the subsequent quorum fails.
            self.db.apply_replica(key, version)
            self.exchange(key, version)
            return version


class ClusterHandler(Handler):
    def handle(self):
        self.db = Database(self.server.directory)
        try:
            super().handle()
        finally:
            self.db.close()

    @property
    def storage(self):
        return Replicas(self.server, self.db)

    def replica_key(self):
        path = urlsplit(self.path).path
        return unquote(path[len("/replica/"):]) if path.startswith("/replica/") else None

    def do_GET(self):
        key = self.replica_key()
        if key is None:
            return super().do_GET()
        data = self.db.read(key)
        self.reply(200, [data[0].value, data[0].ts] if data else None)

    def do_PUT(self):
        key = self.replica_key()
        if key is None:
            return super().do_PUT()
        self.apply_version(key, deleted=False)

    def do_DELETE(self):
        key = self.replica_key()
        if key is None:
            return super().do_DELETE()
        self.apply_version(key, deleted=True)

    def apply_version(self, key, deleted):
        try:
            size = int(self.headers.get("Content-Length", "0" if deleted else "-1"))
            tag = int(self.headers["X-Dynamo-Version"])
            if not key or not 0 <= size <= MAX_VALUE_BYTES or tag < 1:
                raise ValueError
            body = self.rfile.read(size)
            if len(body) != size or (deleted and size != 0):
                raise ValueError
            self.db.apply_replica(key, versioned(None if deleted else body.decode(), tag))
        except (TypeError, ValueError):
            return self.reply(400, {"error": "invalid replica write"})
        self.reply(200, None)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--members", required=True, help="JSON file mapping node names to [host, port]")
    parser.add_argument("--node", required=True)
    parser.add_argument("--data-dir", required=True)
    parser.add_argument("--bind", help="override local listen host")
    parser.add_argument("--port", type=int, help="override local listen port")
    parser.add_argument("--peer-timeout", type=float, default=1.0)
    args = parser.parse_args()
    with open(args.members) as file:
        members = json.load(file)
    if args.node not in members or len(set(map(tuple, members.values()))) != len(members):
        parser.error("supply a distinct endpoint per member and a configured node name")
    host, port = members[args.node]
    with ThreadingHTTPServer((args.bind or host, args.port if args.port is not None else port), ClusterHandler) as server:
        server.name = args.node
        server.members = members
        server.rank = sorted(members).index(args.node)
        server.directory = args.data_dir
        server.peer_timeout = args.peer_timeout
        server.writer_lock = threading.Lock()
        Database(args.data_dir).close()
        print(f"Listening on port {server.server_port}", flush=True)
        server.serve_forever()


if __name__ == "__main__":
    main()
