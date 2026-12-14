"""Transactional storage for a single DynamoKV node."""
import json
import sqlite3
from pathlib import Path

from .config import MAX_VALUE_BYTES
from .vector_clock import Version, reconcile


class Database:
    def __init__(self, directory):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        self.connection = sqlite3.connect(directory / "node.sqlite3")
        self.connection.execute("PRAGMA synchronous=FULL")
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS entries (target TEXT, key TEXT, versions TEXT, "
            "PRIMARY KEY (target, key))"
        )
        self.connection.execute(
            "CREATE TABLE IF NOT EXISTS sequence (id INTEGER PRIMARY KEY CHECK(id=1), counter INTEGER)"
        )
        with self.connection:
            self.connection.execute("INSERT OR IGNORE INTO sequence VALUES (1, 0)")

    def close(self):
        self.connection.close()

    def read(self, key, target=""):
        row = self.connection.execute(
            "SELECT versions FROM entries WHERE target=? AND key=?", (target, key)
        ).fetchone()
        if row is None:
            return []
        return [Version(tuple(map(tuple, clock)), value, ts)
                for clock, value, ts in json.loads(row[0])]

    def _save(self, key, versions, target):
        payload = json.dumps([(v.clock, v.value, v.ts) for v in versions])
        self.connection.execute(
            "INSERT OR REPLACE INTO entries VALUES (?, ?, ?)", (target, key, payload)
        )

    def put(self, key, value):
        if len(value.encode()) > MAX_VALUE_BYTES:
            raise ValueError("value exceeds 10KB")
        return self._write(key, value)

    def delete(self, key):
        return self._write(key, None)

    def _write(self, key, value):
        with self.connection:
            self.connection.execute("UPDATE sequence SET counter=counter+1 WHERE id=1")
            counter, = self.connection.execute("SELECT counter FROM sequence WHERE id=1").fetchone()
            version = Version((("local", counter),), value, counter)
            self._save(key, [version], "")
        return version

    def apply_replica(self, key, version):
        """Keep the greatest cluster version, including on duplicate delivery."""
        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            current = self.read(key)
            if not current or version.ts > current[0].ts:
                self._save(key, [version], "")

    def save_hint(self, target, key, version):
        if not target:
            raise ValueError("hint requires a destination")
        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            self._save(key, reconcile(self.read(key, target) + [version]), target)

    def pending_hints(self):
        return list(self.connection.execute("SELECT target,key FROM entries WHERE target != ''"))

    def acknowledge_hint(self, target, key, delivered):
        if not target:
            raise ValueError("hint requires a destination")
        with self.connection:
            self.connection.execute("BEGIN IMMEDIATE")
            remaining = [v for v in self.read(key, target) if v not in delivered]
            if remaining:
                self._save(key, remaining, target)
            else:
                self.connection.execute("DELETE FROM entries WHERE target=? AND key=?", (target, key))
