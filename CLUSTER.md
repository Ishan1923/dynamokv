# Run three independent DynamoKV nodes

Save the following as `members.json` and use the same membership on every node.

```json
{"a":["127.0.0.1",8101],"b":["127.0.0.1",8102],"c":["127.0.0.1",8103]}
```

Start each command in a separate terminal from the repository root.

```sh
python3 -m kvstore.replicated --members members.json --node a --data-dir data/a
python3 -m kvstore.replicated --members members.json --node b --data-dir data/b
python3 -m kvstore.replicated --members members.json --node c --data-dir data/c
```

Write through one node and read through another.

```sh
curl --fail -X PUT --data-binary alice http://127.0.0.1:8101/kv/user-1
curl --fail http://127.0.0.1:8102/kv/user-1
```

Each process owns a separate SQLite database. Every member is a replica of every key. A coordinator queries a majority for the highest version and replicates the new value to a majority before acknowledging a write. Concurrent puts are ordered by numeric version, using the coordinator rank to break ties. Reads copy the highest observed version back to a majority before returning it. A recovered replica catches up when the key is read or written again. A 503 during replication can leave a partial write visible.

Keep node names, membership, and individual data directories stable across restarts. Start with fresh directories dedicated to this cluster. Membership changes and background catch-up are outside this implementation. Use trusted private links for multi-host testing: replace loopback with reachable addresses. Client and peer routes share a port and have no authentication or TLS.

See the [HTTP client contract](CLIENT_API.md) for request formats, deadlines, errors, and retry behavior.
