# Helm chart: kvcache

Deploys a full KV Cache cluster on Kubernetes. LLD §7 / §8.

Components installed:
- `control-plane` (StatefulSet, 3 replicas)
- `etcd`         (StatefulSet, 3 replicas; skipped if `byoEtcd: true`)
- `kvstore-node` (DaemonSet, labeled GPU hosts)
- `kvagent`      (sidecar in engine pods — typically injected by mutating webhook)
- `kvcache-operator` (Deployment; manages `KVCacheCluster` / `KVCacheTenant` CRDs)
- ServiceMonitors, Grafana dashboards (5 panels per LLD §6.2)

## Agent session state

Each `kvstore-node` pod keeps agent session state (`agentstate.v1`) in
`node.state.hostPath` on its host, `/var/lib/kvcache-state` by default.

- It survives pod restarts, `helm upgrade` and `helm uninstall`. To erase it,
  delete the directory on each host.
- It is not replicated. A client must keep talking to the node that holds its
  session, and losing the host's disk loses the sessions on it.
- When the disk is full, session writes fail; data already acknowledged stays.
- `node.state.enabled=false` keeps it in memory only: a pod restart erases it.
- Upgrading from a chart without `node.state`: use `--reset-then-reuse-values`
  (Helm 3.14+). `--reuse-values` drops the new defaults and the upgrade fails.

TODO(stephen):
- `Chart.yaml`, `values.yaml`
- templates: `cp-sts.yaml`, `etcd-sts.yaml`, `node-ds.yaml`, `operator-dep.yaml`
- mTLS material via cert-manager `Certificate` resources
- 5 default `PrometheusRule` alerts (LLD §6.2)
