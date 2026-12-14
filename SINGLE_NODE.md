# Run a durable local node

From the repository root, run:

```sh
python3 -m kvstore.server --data-dir ./node-data --port 8080
```

From another terminal:

```sh
curl --fail -X PUT --data-binary 'alice' http://127.0.0.1:8080/kv/user-1
curl --fail http://127.0.0.1:8080/kv/user-1
```

A successful PUT acknowledges a committed SQLite transaction. GET returns the latest value and its version, or HTTP 404 for a missing key. Values are UTF-8 and limited to 10 KiB. Restart with the same data directory to recover acknowledged writes. A lost response leaves the write outcome uncertain. Repeating a PUT creates a new version.

The service binds to loopback and serves one request at a time. Each data directory belongs to one node. Replication between service processes is tracked in issue #6.

See the [HTTP client contract](CLIENT_API.md) for request formats, deadlines, errors, and retry behavior.
