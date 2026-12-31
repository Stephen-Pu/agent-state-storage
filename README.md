<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/work-continuity-dark.svg">
  <img src="docs/assets/work-continuity-light.svg" width="100%" alt="AgentStateStorage. Agents are ephemeral. Their work should not be. A saved checkpoint connects two runs across a process restart.">
</picture>

# Open storage for agentic work

**AgentStateStorage** is a self-hosted storage service for AI agents. Resume a LangGraph thread after a node restart, fork an OpenAI Agents SDK conversation, or copy a workspace snapshot so two agents can edit files independently.

[Try it](#try-it) · [Work state graph](#work-state-graph) · [Architecture](#architecture) · [Capabilities](#capabilities) · [Roadmap](#roadmap) · [Contribute](#contribute)

[![CI](https://github.com/Stephen-Pu/agent-state-storage/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Stephen-Pu/agent-state-storage/actions/workflows/ci.yml)
[Apache-2.0](LICENSE) · [Python SDK](src/sdk/python/README.md) · [Security](SECURITY.md)

A coding agent says it fixed a file. After a crash, the conversation remembers the fix, but the restored file is still the old one. **Which step can the next agent trust?**

Today, one node stores conversation history, framework checkpoints and workspace snapshots. The framework or application saves each separately. The same node provides a separate in-memory KV cache for inference. **Our goal is one recovery point for the work**: a conversation, checkpoint and file revision that agree, even after the sandbox changes. The node does not yet commit them together.

## Try it

**Run the same example twice, with a node restart in between.** No GPU, model download or API key is required. The [example](examples/m1_quickstart.py) runs a LangGraph counter and an OpenAI Agents SDK conversation with a scripted model.

| Starting from an empty directory | First run | After restarting the node |
| --- | ---: | ---: |
| LangGraph counter on the original thread | 1 | 2 |
| Items in the OpenAI Agents conversation | 2 | 4 |

The example also advances a copy of the LangGraph thread without changing the original. [See the restart test](src/sdk/python/tests/test_example.py).

> **For one trusted machine.** This example binds gRPC and metrics to `127.0.0.1`. Local clients can still choose a tenant name. Use synthetic data only, and read [Security](SECURITY.md) before you serve other machines.

**Build once.** On Ubuntu 24.04 with Git and Python 3.11 or 3.12 available, install the C++ gRPC toolchain and build from source. For macOS and troubleshooting, see [BUILD.md](BUILD.md#python-sdk-and-agent-framework-integrations-m1).

```bash
git clone https://github.com/Stephen-Pu/agent-state-storage.git
cd agent-state-storage
sudo apt-get update
sudo apt-get install -y cmake ninja-build g++ pkg-config libssl-dev libcurl4-openssl-dev \
  libgrpc++-dev protobuf-compiler-grpc libprotobuf-dev protobuf-compiler python3-venv
cmake -S src -B build -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build build --target kvstore-node
python3 -m venv .venv
.venv/bin/python -m pip install -e "src/sdk/python[openai-agents,langgraph,test]"
```

**Terminal A** · From the repository root, start the node in the foreground:

```bash
build/kvstore-node/kvstore-node --listen-address 127.0.0.1 --grpc-port 7000 --state-dir ./agent-state
```

**Terminal B** · From the same repository root, run:

```bash
.venv/bin/python examples/m1_quickstart.py
```

Stop the node with Ctrl+C in A, start it again with the **same directory**, then repeat B. Look for `count=2` and `4 items`. Without `--state-dir`, session state lives only in memory. A local copy survives process restarts, not loss of the disk.

### Fork a conversation

With the node still running, save this as `fork_demo.py` and run `.venv/bin/python fork_demo.py`. Each run uses fresh IDs. The branch starts with a copy of the original message. Adding a second message to the branch leaves the original unchanged.

```python
import asyncio
from uuid import uuid4

from agent_state_storage import AsyncClient
from agent_state_storage.openai_agents import AgentStateSession

async def main():
    async with AsyncClient("localhost:7000", tenant="demo") as client:
        first = {"role": "user", "content": "Fix the parser."}
        second = {"role": "user", "content": "Try a smaller patch."}
        original = AgentStateSession(uuid4().hex, client)
        await original.add_items([first])
        branch = await original.fork(uuid4().hex)
        await branch.add_items([second])
        assert await original.get_items() == [first]
        assert await branch.get_items() == [first, second]
        print("original: 1 message | branch: 2 messages")

asyncio.run(main())
```

## Work state graph

Two coding agents start with the same file and try different fixes. Can you reopen the original and both results? The [local sandbox test](src/sdk/python/tests/test_openai_agents.py) models this with a real file, `config.txt`. It copies the base snapshot into two new IDs before either branch writes.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/work-graph-dark.svg">
  <img src="docs/assets/work-graph-light.svg" width="100%" alt="Workspace test: config.txt starts as base in ws. Explicit copies ws-a and ws-b retain different results. The source stays unchanged. Proposed: link a conversation, checkpoint and workspace revision to one work step.">
</picture>

**The boundary matters.** `AgentStateSession.fork()` copies conversation items only. The OpenAI Agents SDK integration can save a turn before it saves the workspace at the end of a run. Reusing the same snapshot ID for two writers lets the last save replace the first. [See the separate-snapshot recipe](src/sdk/python/agent_state_storage/openai_agents.py).

**Design goal:** name the exact conversation position, checkpoint and workspace revision that belong together. On recovery, a missing KV prefix should cost extra computation, never change which files are restored. A checkpoint alone cannot prevent an external action, such as sending an email, from running twice.

[How other systems handle the same situations](docs/comparison.md).

## Architecture

One question drives two different storage policies: **what happens if these bytes disappear?**

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/assets/state-planes-dark.svg">
  <img src="docs/assets/state-planes-light.svg" width="100%" alt="One kvstore-node, two gRPC services. AgentState stores items, records and blobs on local disk with --state-dir. NodeData stores KV prefixes in DRAM. Restart restores agent state and clears KV.">
</picture>

- **Preserve work.** [AgentState](src/core/proto/agentstate.proto) exposes ordered session logs, atomic batches of records with prefix scans, and streamed blobs. With `--state-dir`, the node syncs writes to local disk before acknowledging them. A record batch does not include workspace blobs or conversation updates.
- **Reuse computation.** [NodeData](src/core/proto/node.proto) uses tenant and model identities plus a token prefix index. The [adaptive radix tree](src/kvstore-node/src/prefix/art_index.h) supports longest-prefix matching over BLAKE3 chunk hashes and uses epochs to protect concurrent readers. A client can stream bytes over gRPC with `Reserve → Write → Seal` and `Lookup → Read → Release`. A miss leaves recomputation to the engine.
- **Embed the cache.** The [C ABI](src/include/kvcache/kv_abi.h) provides an in-process path with explicit buffer lifetimes and transfer priorities. Embedding it in two processes does not give them a shared cache.

The [operator](src/operator/README.md) manages Kubernetes resources and certificate rotation. The [Helm chart](src/deploy/helm/kvcache/README.md) registers nodes in etcd but disables KV forwarding by default. Keep a client on one node: registration does not replicate sessions or guarantee cross-node KV hits.

## Capabilities

| Area | What you can use | Boundary |
| --- | --- | --- |
| [OpenAI Agents SDK](src/sdk/python/agent_state_storage/openai_agents.py) | Session history, copy-based forks, remote workspace snapshots | Separate saves; no automatic workspace fork |
| [LangGraph](src/sdk/python/agent_state_storage/langgraph) | Checkpointer, time travel, thread copies, namespaced store | No vector search |
| [Session service](src/sdk/python/README.md) | Python sync and async clients, gRPC, local recovery | One process per state directory, one disk copy |
| [KV cache](src/kvstore-node/README.md) | Configurable DRAM cache and streamed KV bytes | Cached KV lives in DRAM. The node does not yet use the NVMe or object storage tiers, or live cost measurements to decide what to cache. |
| [Inference adapters](src/adapters) | [vLLM interface tests](src/adapters/vllm/README.md) and in-process prefix reuse | Experimental. No verified model run with separate scheduler and worker. SGLang is a shim. |
| [Tenant controls](SECURITY.md) | With mTLS, the session API takes identity from the client certificate | New clusters of the operator let in only listed identities. Elsewhere KV certificate binding is off. Nodes do not enforce quotas or priorities. |

**Deployment limits.** Use trusted clients only. The operator enables mTLS by default; the Helm chart requires explicit plaintext opt-in. The optional TCP memory transport is unauthenticated and off by default. The node does not encrypt stored data at rest. See [SECURITY.md](SECURITY.md) for deployment constraints and private reporting.

**Sizing.** The session API accepts up to 4 MiB per item or record value, 64 MiB per request and 4 GiB per streamed blob. For KV, configure DRAM capacity, write buffers and maximum entry size [on the node](src/kvstore-node/src/runtime/cache_size.cpp) or [in Helm](src/deploy/helm/kvcache/README.md#cached-kv).

## Reliability

These tests exercise a real node process. They check correctness, not throughput or model latency.

| Experiment | What the test checks |
| --- | --- |
| [Kill the node during writes](src/sdk/python/tests/test_crash.py) | Acknowledged appends survive in order; overwritten records and blobs recover within the range of submitted versions. This is not a power-loss test. |
| [Branch a workspace](src/sdk/python/tests/test_openai_agents.py) | Two explicit snapshot copies can diverge while the base file stays unchanged. |
| [Resume a graph](src/sdk/python/tests/test_langgraph_checkpoint.py) | Graph progress survives restart and the saver passes the tested LangGraph conformance checks. |
| [Interrupt a KV upload](src/sdk/python/tests/test_kv_bytes_over_grpc.py) | An incomplete upload cannot be sealed as a cache entry. |

After the build above, you can run the [integration suite](src/sdk/python/tests). The tests start their own nodes on `127.0.0.1`; only the test of the listen address opens ports to other machines, for a moment and without data.

```bash
KVSTORE_NODE_BIN="$PWD/build/kvstore-node/kvstore-node" \
  .venv/bin/python -m pytest src/sdk/python/tests -q
```

## Deletion and holds

When two branches share a file, what should a deletion remove, and what must a hold preserve? For M2, we plan to track those references and report what was deleted or retained. This is not available today.

## Roadmap

M1 delivers a single-node service. The next safety goal is to enforce tenant access rules: revoking an identity should block its requests without changing which data authorized clients see. This is not enforced today.

The milestones below describe design targets, not available APIs.

| Milestone | Target | How to tell it works |
| --- | --- | --- |
| M2 · Work history | Versioned state, consistent forks and recovery, deletion with holds and audit records | Interrupt a coding task, reopen a matching conversation and workspace, then verify which revisions a deletion removed or retained. |
| M3 · Portability and measurement | MCP access and a reproducible agent-trace benchmark | Resume a named task from a second client and report recovery time, first-token latency and cost per turn. |
| M4 · Inference and distribution | Real vLLM and SGLang offload paths, cross-node transfer and optional KV references in work history | Move a request to another worker, verify the actual KV blocks and compare the result with cold inference. |

## Contribute

Start with a failure you can reproduce. Three useful questions:

- **Frameworks:** what should a resumed agent see if a turn completes but the sandbox never saves?
- **Storage:** can a client retry a write after losing the reply without applying the change twice?
- **Inference:** can a worker load the right KV blocks for a mixed-length batch when the scheduler runs elsewhere?

Bring a small trace, a failing test or a design proposal. For security issues, use the [private reporting process](SECURITY.md#reporting-a-vulnerability). For other changes, read [CONTRIBUTING.md](CONTRIBUTING.md), the [build guide](BUILD.md) and the [contributor agreement](CLA.md).

## License and credits

[Apache-2.0](LICENSE) · [NOTICE](NOTICE) · Built by [Stephen Pu](https://github.com/Stephen-Pu).

Thanks to the communities behind vLLM, SGLang, Mooncake, LMCache, NVIDIA Dynamo and NIXL, 3FS, DAOS, Alluxio, BLAKE3, etcd and gRPC.
