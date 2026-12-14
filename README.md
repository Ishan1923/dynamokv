# DynamoKV

DynamoKV is a Python key-value database with durable single-node and replicated HTTP services. It also includes an in-memory simulator for exploring replica placement, conflicts, outages, and repair.

## Follow a request in the simulator

1. The consistent-hashing ring chooses replicas for a key, preferring different data centers.
2. A coordinator sends a write to those replicas. By default, two of three replicas must acknowledge it. In sloppy-quorum mode, a stand-in can accept a write for an unavailable replica.
3. A read needs two preferred replicas to reply by default. The coordinator uses vector clocks to reconcile their versions and returns concurrent values as siblings. The client can pass the returned context into a write to resolve them.

## Explore the demo

[demo.py](demo.py) walks through replicated writes, concurrent updates, hinted handoff, a data-center outage, Merkle-tree repair, and membership changes. Advancing the simulation clock with `tick()` drives gossip and hinted handoff.

Run the demo and tests from the repository root:

```sh
python3 demo.py
python3 -m unittest discover -v
```

## Run the database

Use the [single-node guide](SINGLE_NODE.md) for a local durable HTTP service or the [cluster guide](CLUSTER.md) to run independent replicas with majority reads and writes. See the [HTTP client contract](CLIENT_API.md) for request formats, deadlines, errors, and retries.

## Distributed deletion test results

DELETE writes a durable versioned marker. A quorum read repairs a stale replica with that marker before returning 404. A later PUT can recreate the key.

The comparison used `python3 -B -m unittest discover -v` with the same 18 tests on both runs. The baseline was main commit `e808018` with the three new tests applied.

| Test or group | Baseline | With distributed deletion |
| --- | --- | --- |
| `test_delete_missing_key_and_restart` | Error, HTTP 501 on DELETE | Pass, deleting a missing key succeeds and a later deletion survives restart |
| `test_deleted_value_stays_deleted_after_stale_replica_restarts` | Fail, expected 200 and received 501 | Pass, recovered replica stores the delete version and later accepts an empty-string value |
| `test_minority_cannot_acknowledge_delete` | Fail, expected 503 and received 501 | Pass, isolated node returns 503 and the majority retains the value |
| All 15 pre-existing tests | 15 passed | 15 passed |

Fail-to-pass (F2P): 3 tests, counting the baseline HTTP exception as an unsuccessful test. Pass-to-pass (P2P): 15 tests. Baseline total: 15 passed, 2 failed, 1 error. Feature total: 18 passed, 0 failed, 0 errors.
