# The same situation in other systems

Three situations an agent runs into, and what each system documents for them. Checked on 2026-12-30 against the linked pages. "Not stated" means that those pages do not say, not that the system cannot do it. If a row is wrong or out of date, please open an issue with a link.

## Try two answers from the same conversation

| System | What its documentation says |
|---|---|
| OpenAI Agents SDK | `AdvancedSQLiteSession` [branches a conversation](https://openai.github.io/openai-agents-python/sessions/advanced_sqlite_session/) before a chosen user turn. Not stated for the other session classes. |
| LangGraph | [Forks a thread](https://docs.langchain.com/oss/python/langgraph/use-time-travel) from an earlier checkpoint; the original history stays. |
| Cloudflare Project Think | [Stores conversations as trees](https://blog.cloudflare.com/project-think/) that can be forked. The post calls this API experimental. |
| **AgentStateStorage** | Copies a conversation or a LangGraph thread. A copy takes time and space in proportion to its length. Sharing between branches is planned for M2. |

## Give two agents their own copy of the files

| System | What its documentation says |
|---|---|
| OpenAI Agents SDK | [Saves the files of a sandbox](https://openai.github.io/openai-agents-python/sandbox/guide/) locally or through a client that you provide, and starts a new sandbox from them. |
| LangGraph | Not stated. Checkpoints hold the [state of the graph](https://docs.langchain.com/oss/python/langgraph/persistence). |
| Cloudflare Project Think | Has a [durable virtual file system](https://blog.cloudflare.com/project-think/). Whether a fork of the conversation copies it is not stated. |
| Temporal with the OpenAI Agents SDK | A [published demo](https://temporal.io/blog/introducing-temporal-and-agentic-sandboxes-openai-agents-sdk) snapshots the files and starts a second workflow from them. |
| **AgentStateStorage** | Is such a client for the OpenAI Agents SDK. For two writers, copy the snapshot to two IDs first; there is no automatic fork. |

## Go on after a crash, with files that match the conversation

| System | What its documentation says |
|---|---|
| OpenAI Agents SDK | Saves a [paused run](https://openai.github.io/openai-agents-python/sessions/) and continues it. Whether the conversation and the files are saved together is not stated. |
| LangGraph | Continues from a checkpoint. When you replay from one, [the steps after it run again](https://docs.langchain.com/oss/python/langgraph/use-time-travel), API calls included. |
| Cloudflare Project Think | [Checkpoints inside a running function](https://blog.cloudflare.com/project-think/), and a hook that is called after a restart. In preview. |
| Temporal with the OpenAI Agents SDK | The workflow [continues where it stopped](https://temporal.io/blog/introducing-temporal-and-agentic-sandboxes-openai-agents-sdk); in the demo, the conversation and the workspace snapshot survive too. |
| **AgentStateStorage** | Keeps conversations, checkpoints and snapshots over a restart, but saves each separately, so they may not match. One recovery point for all of them is the goal of M2. |

## Reuse computed KV

These store the KV of inference engines. Unlike the cache in this project, they are used with real engines today.

| System | What its documentation says |
|---|---|
| vLLM | [Offloads KV](https://vllm.ai/blog/2026-09-10-tiered-kv-offloading) to host memory, and from there to a file system, object storage or other instances. |
| SGLang HiCache | [Offloads KV](https://docs.sglang.io/docs/advanced_features/hicache_design.md) to host memory and a storage backend, which instances can share if it is set up for that. |
| **AgentStateStorage** | An in-memory cache on one node. The adapters are experimental, and no real engine has run with it. KV as part of a saved session is planned for M4. |
