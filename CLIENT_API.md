# DynamoKV HTTP client contract

Both services accept requests at `/kv/<key>`. Percent-encode the UTF-8 key, including reserved characters such as `?` and `#`. Keys must be nonempty. Values are UTF-8 text up to 10,240 bytes, including empty strings.

| Request | Successful response |
| --- | --- |
| PUT with a Content-Length and the raw value as the body | 200 with a JSON object containing the integer `version` |
| DELETE with no body | 200 with a new integer `version`, including for an already missing key |
| GET | 200 with a JSON object containing the string `value` and integer `version` |

A single-node PUT or DELETE acknowledges a local SQLite commit. In the cluster, success requires a majority. A retry creates a new version and can overwrite an intervening update. Treat version numbers as opaque to the client.

## Deadlines and retries

Set a total deadline on each client request. For example, the following command spends at most five seconds on the operation:

```sh
curl --max-time 5 --fail-with-body --request PUT --data-binary 'alice' http://127.0.0.1:8080/kv/user-1
```

The deadline above is a client choice. The service can continue processing after the client disconnects. Server socket timeouts apply to individual I/O operations, and replicated requests contact multiple peers. A timeout, lost response, or 503 after a PUT or DELETE leaves its outcome uncertain. Read the key when quorum is available and decide whether another write is appropriate. A read shows the current value and cannot establish which client wrote it.

## Error responses

Handled application errors return a JSON object with an `error` string. Branch on HTTP status in client code.

| Status | Meaning |
| --- | --- |
| 400 | Invalid UTF-8 key or value, or an incomplete PUT body |
| 404 | Missing key or unknown key route |
| 411 | PUT requires a valid nonnegative Content-Length |
| 413 | Value exceeds 10,240 bytes |
| 503 | Storage unavailable or the cluster could not reach a majority |

Use Content-Length framing for PUT. The client API supports GET, PUT, and DELETE. The cluster's replica routes are internal.

DELETE stores a permanent versioned marker. GET returns 404 for the marker. Read repair sends it to stale replicas. A later PUT can recreate the key. Retrying DELETE after another writer recreates the key can delete the newer value. Upgrade every replica before using DELETE.
