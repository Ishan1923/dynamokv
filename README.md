# DynamoKV

DynamoKV is a Python simulator for exploring how a replicated key-value store behaves when nodes fail, recover, or disagree about a value. Each node holds its data in memory. The cluster, network calls, and failure events run inside one Python process.

## Follow a request

1. The consistent-hashing ring chooses replicas for a key, preferring different data centers.
2. A coordinator sends a write to those replicas. By default, two of three replicas must acknowledge it. In sloppy-quorum mode, a stand-in can accept a write for an unavailable replica.
3. A read needs two preferred replicas to reply by default. The coordinator uses vector clocks to reconcile their versions and returns concurrent values as siblings. The client can pass the returned context into a write to resolve them.

## Explore the demo

[demo.py](demo.py) walks through replicated writes, concurrent updates, hinted handoff, a data-center outage, Merkle-tree repair, and membership changes. Advancing the simulation clock with `tick()` drives gossip and hinted handoff.

The demo imports the `kvstore` package. The package layout and basic test are available in [PR #7](https://github.com/Ishan1923/dynamokv/pull/7). To run that review version from a local clone with Python 3 installed:

```sh
git fetch origin review/failure-path-tests
git worktree add --detach ../dynamokv-demo FETCH_HEAD
cd ../dynamokv-demo
python3 demo.py
python3 -m unittest discover -v
```

## Deployment status

The simulator exits when the demo finishes. Data lives in process memory, and clients interact through Python method calls. Restart durability and independent networked nodes are tracked in [issue #1](https://github.com/Ishan1923/dynamokv/issues/1). The client API and operational requirements are tracked in [issue #2](https://github.com/Ishan1923/dynamokv/issues/2).
