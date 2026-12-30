# kvstore-node

Data-plane node process. One per GPU host (D-DEPLOY-1, co-located default).

## Subsystems

| Dir          | Subsystem                               | LLD §  |
| ------------ | --------------------------------------- | ------ |
| `tier/`      | ③ 5-tier storage (HBM/Pinned/DRAM/NVMe/Cold) | §3.3 |
| `prefix/`    | ② ART prefix-reuse engine               | §3.2   |
| `ingest/`    | ④ Streaming-write engine                | §3.4   |
| `transport/` | ⑤ NIXL data plane + Priority Scheduler  | §3.5   |
| `meta/`      | Local metadata (RocksDB)                | §2.3   |
| `qos/`       | ⑨ Tenant / quota / priority library (tested; the node does not use it yet) | §5.1   |
| `security/`  | ⑩ mTLS + RBAC + audit                   | §5.2   |
| `cluster/`   | ⑦ Etcd client, membership FSM           | §4.1   |
| `routing/`   | ⑥ HRW + Bloom sketch view               | §4.2   |
| `obs/`       | ⑫ Prometheus metrics + logs             | §6.2   |

## What the cache keeps

Everything that fits. A [policy](../core/common/value_policy_kv.cpp) can compare the
cost of fetching an entry with that of computing it again, but it gets no live
costs yet, so every write is stored.

## Build

```bash
cmake --build build --target kvstore-node
```

## Runtime layout

- cgroup: 4–8 vCPU, 100–300 GB DRAM, 1–2 dedicated NVMe (LLD §7.1)
- NUMA pinning: avoid cross-socket DRAM ↔ NVMe traffic
- Exposes:
    - UNIX socket / shmem to KVAgent
    - gRPC to clients (all calls, and the bytes of cached KV with `Write`, `Read`)
    - gRPC to peer nodes (NIXL Pull control + cluster RPCs)
    - gRPC to Control Plane (`control-plane/`)
