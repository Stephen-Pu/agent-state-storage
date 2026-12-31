# Security

## Reporting a vulnerability

Please report vulnerabilities privately through GitHub: **Security → Report a vulnerability** on this repository. Do not open a public issue.

We aim to acknowledge a report within 3 working days and to agree on a fix and disclosure date with you.

## What the code does today

This table describes the current code, including the gaps. It is updated with the code.

| Area | Today | Where |
|---|---|---|
| Node gRPC transport | **mTLS when TLS material is configured.** The node refuses to start with incomplete or unusable material. It picks up renewed files while it runs, for new connections; if those are unusable, it refuses new connections until they are repaired. The operator turns mTLS on by default, with a CA it generates. The Helm chart cannot set it up yet: it installs only after `node.allowPlaintext=true`. | `kvstore-node/src/grpc/grpc_server.*`, `operator/internal/controller/tls.go`, `deploy/helm/kvcache/README.md` |
| Session API tenant (`agentstate.v1`) | With mTLS the tenant is resolved **from the client certificate**; a request naming another tenant gets `PERMISSION_DENIED`. Without TLS the request's tenant field is trusted (local development only). Every stored key starts with the tenant. | `kvstore-node/src/session/agent_state_service.*`, `main.cpp` (`EnableCertTenant`) |
| Tenant identity (KV `NodeData`) | The code can resolve the tenant **from the client certificate** and reject a request that names another tenant, but the node binary does **not** turn this on yet (see Known gaps). | `kvstore-node/src/security/mtls.*`, `grpc/node_data_service.cpp` (`EnableTenantCertBinding`) |
| Cross-tenant isolation of cached state | Every state identity includes the tenant, so one tenant cannot look up or probe another tenant's prefixes. Quotas are not enforced yet (see Known gaps). | `core/common/state_identity.h`, `core/common/locator.h` |
| Encryption at rest | **None in the node today.** AES-256-GCM, authenticated, is built for the cold tier (`EncryptingColdTier`), but the node does not use the cold tier yet. Agent state in `--state-dir` is not encrypted; use an encrypted disk. | `kvstore-node/src/tier/encrypting_cold_tier.*` |
| Deserialization | No Python `pickle` or other object deserialization on any wire path. The wire formats are protobuf / gRPC and the C ABI. | — |
| Regulated mode | Optional fail-closed startup gate: refuses to start unless every configured audit sink and requirement check passes. | `kvstore-node/src/security/regulated_mode.*`, `audit.*` |

## Known gaps

- ⚠️ **Outside of new operator clusters, a certificate is not bound to its tenant.** With mTLS on, and without the mode `OnlyListed` below, any client holding a certificate from the cluster CA can name any tenant in its requests. The check exists (`NodeDataServiceImpl::EnableTenantCertBinding`) but `kvstore-node` never enables it.
- ⚠️ **The settings of a `KVCacheTenant` are not enforced.** The operator checks its quotas, priority, `dataName` and `allowedIdentities` and publishes them to etcd. A tenant can use more than its quota. An identity that is not on the list is refused only with the mode `OnlyListed`. [New clusters of the operator](src/operator/README.md#let-in-only-whom-the-list-names) have it; in older ones it has to be turned on, and the Helm chart does not have it. Without it, nodes with mTLS only [count and log](src/operator/README.md#what-would-change-if-the-list-counted) what the list would change.
- ⚠️ **Regulated mode does not check the other nodes.** The startup gate checks the addresses given on the command line: every etcd address and the cold tier. The addresses of peer nodes come from etcd while the node runs, and it dials them without a check.
- ⚠️ **Without TLS the session API trusts the request's tenant.** Anyone who can reach the port can read or erase any tenant's agent state by naming the tenant. The node prints a startup warning in this mode; it does not refuse to start.
- ⚠️ **A node started without TLS material listens in plaintext on `0.0.0.0`.** That is meant for local development only, and `--listen-address 127.0.0.1` keeps other machines out. In this mode the tenant is whatever the client claims. Always configure mTLS outside a single machine.
- ⚠️ **The metrics port has neither TLS nor a login**, also with mTLS on. It listens on the same address as the gRPC port.
- ⚠️ **The TCP memory transport has no authentication and no encryption.** Whoever can connect to it can read and write the memory pool that holds cached KV being written. It is off unless you select it (`node.nixlBackend` in the Helm chart, `nixlBackend` of a `KVCacheCluster`, or `KVCACHE_NIXL_BACKEND`), and the node then prints a warning. Older Helm charts selected it. It listens on `127.0.0.1`, so other processes on the same host can reach it, and other hosts only if `KVCACHE_NIXL_BIND_HOST` is set. Agent sessions do not use this memory. Clients can do without this transport: `NodeData.Write` and `NodeData.Read` carry cached KV over gRPC, which mTLS protects when TLS material is configured.
- ⚠️ **With the TCP memory transport, a client chooses where the node connects.** A `Fetch` names an IPv4 address and a port, and the node connects there and sends the cached entry. It does not check that this is the client, not even in regulated mode. Anyone who can call the gRPC port can therefore send content of their own to services that only the node can reach. `NodeData.Read` answers on the client's own connection instead. If you need this transport, limit with a firewall what the node can connect to; the nodes of the Helm chart use the host network, where a Kubernetes NetworkPolicy usually has no effect.
- ⚠️ **The Helm chart has no mTLS.** Nodes installed with it serve plaintext on the host network. Session data on the host is not tied to an owner either: an install with the same namespace and release name on the same host opens it.
- ⚠️ **Only an etcd that the operator creates has access control.** Its clients use TLS and log in, and each kind can write its own keys only ([how](src/operator/README.md#access-control-in-etcd)). Three others have none: the etcd of the Helm chart, an external one (`byoEtcd`), and one that an earlier operator created, until you switch it. Whoever can connect to those can change the tenants, their identities and the list of nodes. Keep other pods away from them with a NetworkPolicy.
- ⚠️ **The list of nodes can be changed in another way.** The gRPC port of the control plane is plaintext and accepts any caller, which can register a node there. All nodes share one etcd user, so a node can also change the entry of another one.
- Nothing that the node stores is encrypted at rest: neither agent state on disk nor cached KV in memory.

## Fixed

There is no release yet. If you run a node that you built from `main`, build it again from the commit given here or a newer one.

| Fixed in | What a client could do before |
|---|---|
| `ad55180` (2026-12-30) | With access to the gRPC port, also over mTLS: name any address in a `Fetch`, so that the node wrote cached KV there or crashed. Agent sessions are served by the same process. |
| `ad55180` (2026-12-30) | `Reserve` a slot and `Publish` it without writing: it then read what the client before, possibly of another tenant, had written there. |
| `ad55180` (2026-12-30) | `Publish` more bytes than it had reserved, so that the entry took in the memory after its slot. |
