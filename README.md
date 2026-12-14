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
