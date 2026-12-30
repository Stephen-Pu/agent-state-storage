# Helm chart: kvcache

Deploys a full KV Cache cluster on Kubernetes. LLD §7 / §8.

Components installed:
- `control-plane` (StatefulSet, 3 replicas)
- `etcd`         (StatefulSet, 3 replicas; skipped if `byoEtcd: true`)
- `kvstore-node` (DaemonSet, labeled GPU hosts)
- `kvagent`      (sidecar in engine pods — typically injected by mutating webhook)
- `kvcache-operator` (Deployment; manages `KVCacheCluster` / `KVCacheTenant` CRDs)
- ServiceMonitor and alert rules, if the cluster has the Prometheus operator

## Install

```bash
helm install kvcache src/deploy/helm/kvcache --set node.allowPlaintext=true
```

### Resource types of the operator

`helm install` adds the `KVCacheCluster` and `KVCacheTenant` types to the
Kubernetes cluster if they are missing. It does not change types that are already
there, and `helm upgrade` does neither. So apply them yourself before each upgrade,
and before an install where they exist:

```bash
kubectl apply -f src/deploy/helm/kvcache/crds/
```

The operator exits every two minutes while they are missing. `helm uninstall`
keeps them, because deleting a type deletes every object of that type.

If you ever applied the types from `src/deploy/k8s/crd`, apply your `KVCacheTenant`
manifests again after the command above. That copy did not know `allowedIdentities`:
`kubectl` refuses the field by default, but with `--validate=false` or `warn` the
tenant was stored without it.

### Transport security

This chart cannot set up mTLS yet. The nodes serve gRPC in plaintext on every
network of their hosts, port 7000, and trust the tenant each request names:
anyone who can reach the port can read or erase any tenant's sessions. The
install therefore stops until you accept this with `node.allowPlaintext=true`.
Do so only on an isolated network. `mtls.enabled=true` stops the install too,
instead of being ignored.

Clusters created through the operator (`KVCacheCluster`) do get mTLS.

### etcd

The nodes register in etcd, and the control plane finds them there.

This etcd has no TLS and no users: whoever can connect to it can change what it
holds. An etcd that the operator creates for a `KVCacheCluster` has both. For an
external one that has them, set `KVCACHE_ETCD_CA`, `KVCACHE_ETCD_USER` and
`KVCACHE_ETCD_PASSWORD_FILE` in the pods; the chart has no values for them.

Each node serves the agent sessions and the cached KV that were written to it, and
nothing else. So a client must keep to one node. Nodes can also forward calls for
cached KV to each other, but the chart turns that off (`KVCACHE_KV_FORWARDING`):
writes and lookups often choose different nodes, and most lookups then miss.

With `etcd.byoEtcd=true`, give each release an etcd of its own. The keys do not
contain the name of a release, so two releases on one etcd would act as one cluster.

### Memory transport

Clients send and get cached KV over gRPC (`NodeData.Write`, `NodeData.Read`).
`node.nixlBackend` adds a second way:

- `loopback`, the default: none.
- `tcp`: it has no authentication and no encryption. Until now it was the
  default. A client that sends to the slot directly or uses `Fetch` needs it.
- `ucx` (RDMA): it needs a node image built with `-DKVCACHE_ENABLE_UCX=ON`. The
  image from `Dockerfile.kvstore-node` does not have it, and a node started with
  `ucx` exits.

`helm upgrade --reuse-values` keeps `tcp` from an older chart. Add
`--set node.nixlBackend=loopback`, or use `--reset-then-reuse-values`.

## Cached KV

Each node keeps cached KV in its own memory. A restart, and so every upgrade,
empties it. The NVMe and cold tiers are not connected yet: their settings have no
effect, and the node says so when it starts.

| Value (`node.tier.`) | Default | What it is |
|---|---|---|
| `dramBytes` | `96Gi` | Finished entries. When it is full, the least useful ones go |
| `pinnedBytes` | `8Gi` | Entries that are being written. Each takes `maxEntryBytes`, so 128 at a time |
| `maxEntryBytes` | `64Mi` | The largest entry. Larger ones are refused with `INVALID_ARGUMENT` |

A node does not start, and its log says why, if a size cannot be read, if
`pinnedBytes` is not a multiple of `maxEntryBytes`, or if `pinnedBytes` and
`dramBytes` take more than nine tenths of the memory limit of the pod. On smaller
machines, lower them together with `node.resources`.

Before this version the nodes ignored these values and kept at most 64 MiB. After
an upgrade they really take the memory, also with values of your own.

## Agent session state

Each `kvstore-node` pod keeps agent session state (`agentstate.v1`) on its
host, in `<node.state.hostPath>/<namespace>/<release>`, by default under
`/var/lib/kvcache-state`.

- It survives pod restarts, `helm upgrade` and `helm uninstall`. To erase it,
  delete the directory on each host.
- An install with the same namespace and release name on the same host opens the
  existing data, also when it belongs to another Kubernetes cluster. Nothing
  checks the owner yet: erase the directory before you give a host away.
- It is not replicated. A client must keep talking to the node that holds its
  session, and losing the host's disk loses the sessions on it.
- When the disk is full, session writes fail; data already acknowledged stays.
- `node.state.enabled=false` keeps it in memory only: a pod restart erases it.
- Upgrading from an older chart: use `--reset-then-reuse-values` (Helm 3.14+)
  together with `--set node.allowPlaintext=true`. `--reuse-values` drops the new
  defaults and the upgrade fails.

If you installed the chart while it stored state directly in `node.state.hostPath`
(there is a `records.log` in that directory), the new version does not find it
and starts empty. Move it first, on each host:

1. Stop the clients, then `helm uninstall` so that no node writes.
2. Copy `records.log` and `blobs/` into `<hostPath>/<namespace>/<release>/`.
   Keep the originals.
3. Install the new version and read back one old session and one of its blobs.
4. If something is missing, uninstall and go back to the old version; the
   originals are unchanged. Otherwise delete them.

TODO(stephen):
- `Chart.yaml`, `values.yaml`
- templates: `cp-sts.yaml`, `etcd-sts.yaml`, `node-ds.yaml`, `operator-dep.yaml`
- mTLS material via cert-manager `Certificate` resources (see Transport security)
- 5 default `PrometheusRule` alerts (LLD §6.2)
