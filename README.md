# raft-rs

A Raft consensus algorithm implementation in Rust, built for learning purposes.

> **Not production ready.** This project is an educational exercise. It has no disk persistence, incomplete error handling, and known correctness gaps. Do not use it in any real system.

## What is Raft ?

Raft is a consensus algorithm designed to be understandable. It allows a cluster of nodes to agree on a shared state even in the presence of failures, as long as a majority of nodes remain reachable. The original paper is [In Search of an Understandable Consensus Algorithm](https://raft.github.io/raft.pdf) by Ongaro and Ousterhout (2014).

## What this implements

- Leader election with randomized timeouts
- Log replication via `AppendEntry` RPCs
- Heartbeats
- Cluster membership changes (joint consensus)
- A simple key/value state machine (`u64 → u64`)
- Custom binary serialization (no external crates)
- TCP networking using `std::net`

## Constraints

This project uses **zero external crates** — not even common ones like `serde` or `rand`. Everything is built on the Rust standard library. This is an intentional constraint to maximise learning.

## Known limitations

- No disk persistence — the log lives in memory only, all state is lost on restart
- Fixed-size TCP read buffer — messages larger than 2048 bytes are corrupted
- Node IDs are generated from `SystemTime` nanoseconds and are not collision-safe
- Several protocol paths are stubbed with `todo!()`

## Running

Start a first node, it will elect itself leader: 
```
cargo run -- 127.0.0.1:8000 127.0.0.1:7000
```

Start additional nodes, pointing at the first as bootstrap server:
```
cargo run -- 127.0.0.1:8001 127.0.0.1:7001 127.0.0.1:8000
cargo run -- 127.0.0.1:8001 127.0.0.1:7002 127.0.0.1:8000
```

Connect a client:
```
cargo run -- -c 127.0.0.1:7000
```

Send requests from client:
```
Upsert 3 14
Upsert 42 500
Get 3
Delete 3
```
