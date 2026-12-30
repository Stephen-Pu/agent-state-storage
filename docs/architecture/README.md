# Architecture Diagrams

One picture of what runs today, one of the next milestone, and three documents about the KV design.

## What runs today (M1)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/architecture-dark.svg">
  <img alt="System architecture as of M1. Agents (OpenAI Agents SDK, LangGraph, your own loop: shipped; MCP clients: M3) reach the session-state plane through the Python SDK and gRPC, where mTLS supplies the tenant. Inference engines (vLLM: partial, the connector interface has not run with a real engine; SGLang and Dynamo: M4; TensorRT-LLM: later) reach the KV-cache plane through the C ABI and gRPC, where tenant binding is still off. Inside one kvstore-node process: session state, agentstate.v1 with items, records and blobs, fsynced before acknowledgement, one replica on local disk; and the KV cache, NodeData with a content-identity prefix index and a DRAM tier; the keep-or-recompute policy gets no cost data yet, and the NVMe and S3 or Alluxio tiers are built but not connected. A planned session tree with erase, hold and audit (M2) spans both planes. Around the node: a control plane (etcd membership, HRW routing, operator and CRD: shipped; tenant quotas: partial, not enforced yet) and peer nodes (lookup forwarding: shipped; cross-node data path: M4)." src="../assets/architecture-light.svg" width="100%">
</picture>

## The session tree (design for M2, not available yet)

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="../assets/session-tree-dark.svg">
  <img alt="Session tree, the M2 design: snapshots s0 to s4 that each capture history, memory, workspace and the KV prefix; a crash at s3 resumed from s2; three copy-on-write forks from s2; and an erase that cascades to memory, embeddings, KV prefix and snapshot references, producing a receipt while a legal hold keeps the audit log. Already working in M1: resume after a restart, fork by copy, and framework snapshots." src="../assets/session-tree-light.svg" width="100%">
</picture>

## The KV design

> These are **design** diagrams: they show the target, not what runs today. For example, the node caches KV in memory only, tenant quotas are not enforced yet and the vLLM connector has not run with a real engine. The [capabilities table](../../README.md#capabilities) says what works.

| Diagram | Audience | Focus |
|:---|:---|:---|
| **[System Overview](./system-overview.md)** | Architects, ops | Deployment topology — Control Plane + GPU Node Pool + Cold Tier |
| **[Integration & Transport Stack](./integration-stack.md)** | Integrators, eng leads | Layered stack from engines down to hardware |
| **[NVIDIA Storage-Next / CMX Integration](./cmx-integration.md)** | Strategy, customers | Phase 2 plan: kvcache as multi-tenant layer above CMX |

They are written in [Mermaid](https://mermaid.js.org/), which GitHub renders natively. To edit, open the `.md` file and modify the Mermaid block; no graphics tool needed.

For pixel-perfect alternatives (Inkscape / Excalidraw / drawio source), see the corresponding `.svg` / `.excalidraw` files in this directory once added.

---

## Quick view

### System overview (snapshot)

```
   ┌─ Control Plane (3×) ─┐         ┌─ GPU Node Pool ─┐         ┌─ T4 Cold ─┐
   │ Membership Manager   │ ◀────── │ Engine + KAgent │ ──────▶ │ S3 / OSS  │
   │ Tenant Manager       │  gRPC   │ + KVStore Node  │  Alluxio│ / GCS /   │
   │ Routing Coordinator  │         │ + 5-tier (HBM   │         │ Azure Blob│
   │ (3D quota · HRW)     │         │ /Pinned/DRAM/   │         │           │
   │                      │         │ NVMe/Cold)      │         │           │
   └──────────────────────┘         └────────┬────────┘         └───────────┘
                                             │
                                  cross-node NIXL Pull
                                  (server-initiated)
```

### Integration stack (snapshot)

```
Workflow:   vLLM | SGLang | TRT-LLM | AIBrix | (Dynamo P1)
              │
APIs:       C ABI | Python (cffi) | Go | Rust (P2)
              │
Core ABI:   lookup · reserve · publish · fetch · seal · release
              │
Engine:     ② Prefix-reuse ART  ③ 5-Tier Storage  ④ Streaming Ingest
              │
Transport:  NIXL  →  GDR · UCX · GDS · NVLink · TCP   (HIXL = Phase 2)
              │
Hardware:   GPU · NIC · NVMe · Object Storage
```

See linked documents for the rendered Mermaid versions with full annotations.
