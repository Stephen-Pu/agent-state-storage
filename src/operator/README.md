# operator

Kubernetes operator for KV Cache. LLD §8.2.

## CRDs (MVP)

- `KVCacheCluster` — declares a cluster: node replica count, tier
  capacities, NIXL transport, etcd binding, cold-storage binding for the
  T4 tier.
- `KVCacheTenant` — declares a tenant: namespace, 3D quota, priority
  class.

## What the reconciler actually does

Each `KVCacheCluster` drives a four-resource desired-state tree:

| Resource | Naming | Purpose |
|----------|--------|---------|
| `ServiceAccount` | `<cluster>-sa` | identity for `kvstore-node` and control-plane pods |
| `ConfigMap` | `<cluster>-config` | cluster identity, NIXL backend, tier sizes, etcd endpoints |
| `Service` (headless) | `<cluster>-nodes` | per-pod DNS + gRPC / metrics ports for kvstore-node |
| `StatefulSet` | `<cluster>-nodes` | `kvstore-node` replicas; per-pod PVC for agent session state, and one more when the NVMe tier is configured |
| `Service` (headless) | `<cluster>-etcd` | etcd client + peer ports — emitted unless `byoEtcd: true` |
| `StatefulSet` | `<cluster>-etcd` | 3-replica in-cluster etcd peer group; per-pod PVC for `/var/lib/etcd` |
| `ConfigMap` | `<cluster>-tenants` | which tenant owns which data; stays when the cluster is deleted, see [Whose data it is](#whose-data-it-is) |
| `Secret` | `<cluster>-etcd-access` | certificates of etcd and the passwords of its users; see [Access control in etcd](#access-control-in-etcd) |
| `Service` (headless) | `<cluster>-cp` | control-plane gRPC (7101) and HTTP (7100: `/readyz`, `/metrics`) ports |
| `StatefulSet` | `<cluster>-cp` | 3-replica control-plane, leader-elected through etcd; only with `spec.controlPlane.image` |
| `Secret` (kubernetes.io/tls) | `<cluster>-mtls` | self-signed CA + leaf cert; mounted at `/etc/kvcache/tls/` on every pod, except the CA key, which only the operator reads |

The node image does not contain the control plane. Build its image with
`make docker-image-cp` and set `spec.controlPlane.image`. Without it the
operator makes no control plane, and the condition `ControlPlaneReady` says so;
nodes, sessions and certificates do not depend on it. Removing the image from
the spec does not remove a control plane: it keeps the image it has. A
StatefulSet `<cluster>-cp` that this cluster does not own, for example one of a
deleted cluster with the same name, is left as it is (`NotOwned`). `Ready` is
only about the nodes. The control plane does not use the mounted certificate yet:
its gRPC port is plaintext and accepts any caller.

Two more controllers reconcile `KVCacheTenant` CRs. The first one validates the
spec (`tenantID` hex, parseable quota quantities, allowed
`defaultPriority`, parent `clusterRef` in the same namespace) and
publishes the quota to `/kvcache/tenants/<cluster>/<tenant_id>`
in the per-cluster etcd. The second one writes [one list of all
tenants](#whose-data-it-is), with their data and their identities, to
`/kvcache/identities/<cluster>/list`. The conditions `Validated`, `Published`
(the quota), `DataBound` and `IdentitiesPublished` land on `.status.conditions`.
Compare their `observedGeneration` with `.metadata.generation`: only when they are
equal is the condition about the current spec.

**Published does not mean enforced.** No quota and no priority of a `KVCacheTenant` has
an effect on what the nodes or the control plane do. `dataName` and `allowedIdentities`
have one [in new clusters](#let-in-only-whom-the-list-names), and in older ones if you turn
it on. Otherwise a node with
mTLS takes the tenant of the agent session API from the client certificate (SPIFFE path,
else CN): any certificate that the cluster's CA signed is accepted as the tenant it names.
Deleting a `KVCacheTenant`
leaves its quota in etcd, and `deletionPending` erases nothing.

### Whose data it is

Nodes store data under the name in the client certificate, for example `acme`. A
`tenantID` has 32 hex digits. `dataName` connects the two, and no data is moved:

```yaml
spec:
  clusterRef: demo
  tenantID: 0123456789abcdef0123456789abcdef
  dataName: acme            # the data that clients with this name in the certificate have today
  allowedIdentities:
    - cn: acme
```

Without `dataName`, a new tenant asks for data with its `tenantID` as the name.
Taking the field out again changes nothing.

**A tenant asks. Whoever manages the `KVCacheCluster` approves it there**
([one case](#a-new-cluster-with-this-mode) needs no approval). Until then
`DataBound` or `IdentitiesPublished` is `False` with the reason `NeedsApproval`, and the
message has what to add:

```yaml
kind: KVCacheCluster
spec:
  tenantData:
    approvals:
      - dataName: acme
        tenantUID: 0f6b…        # metadata.uid of the KVCacheTenant
        fromTenantUID: 93c1…    # the earlier owner, if the operator knows one,
        freeSince: 12           # and the version of the list since which it does not have the data
        recordID: 7ad2…         # metadata.uid of the ConfigMap <cluster>-tenants
        volumesVersion: 1       # only once volumes of another cluster were taken over
  tenantIdentities:
    - tenantUID: 0f6b…
      cn: acme                  # the entry of allowedIdentities, all of it
```

| | `tenantData.approvals` | `tenantIdentities` |
|---|---|---|
| Says | who gets this data | who may act for this tenant |
| Counts | once, when the ConfigMap gets the new owner | for as long as it is there |
| Taking it out later | takes nothing away; change the `dataName` of the tenant or delete it | takes the identity off the list, also if the spec of the tenant is not valid |

- **Find out whose data it is before you approve.** The operator knows the tenants of
  its record, not who has stored something on the nodes. Unless they
  [let in only whom the list names](#let-in-only-whom-the-list-names), they take data under
  any name, so this is also needed for data that is called like a `tenantID`.
- **After a [takeover of volumes](#volumes-of-an-earlier-cluster), approvals of data from
  before do not count any more,** unless the tenant has the data already: the name can be on
  the volumes, with data of somebody else. The number `volumesVersion` in the ConfigMap goes
  up. The message says which one an approval needs now, and which volumes to look at; the
  ConfigMap has all of them in `volumesTakenOver`, also one that is just being taken over. A tenant that goes back to a name
  that it gave up before the takeover needs one as well.
- **All values must match, and an entry has one name:** a `spiffeID` or a `cn`. An entry
  of `allowedIdentities` with both is left out until you write two, and each needs its own
  approval.
- **A certificate with a SPIFFE ID counts only by that.** A `cn` is for certificates
  without one. Otherwise a certificate would still get in by its `cn` after you have taken
  out its `spiffeID`. A certificate with two SPIFFE IDs is not accepted.
- **To withdraw an identity in a hurry, change nothing else in that update.** The API
  server takes an update as a whole or not at all: if a new entry in it is not valid, the
  old one is still there. Read the `KVCacheCluster` again, then the list in
  `<cluster>-tenants`, and add the replacement afterwards.
- **The operator reads the approvals again right before it writes.** Taking one out does
  not stop a write that is already under way, so look at the conditions afterwards.
- **An approval takes nothing from the tenant that has it,** data or identity. What is
  not approved does not stand in the way of others.
- **Keep the two roles apart.** Someone who can change the `KVCacheCluster` or the
  ConfigMap `<cluster>-tenants` can give data to anybody, and let everybody in. A right to create
  `KVCacheTenant`s is not enough for that.

- **A tenant ID, a name of data and an identity each belong to one tenant.** A later
  `KVCacheTenant` that asks for one of them does not get it, and the first one keeps
  it. If two new ones ask for the same, neither gets it. `DataBound` and
  `IdentitiesPublished` turn `False` and name the other tenant. For an identity, only
  that entry is left out.
- **To move an identity**, add it to the `allowedIdentities` of the other tenant and
  approve it for that one in place of the first. The list passes through a version in
  which nobody has it. **Do this only if the same workload changes its tenant.** If
  somebody else is to act for the other tenant, give them a new identity: the old
  certificate stays valid until it expires, and whoever has it would get in as well.
- **A deleted tenant leaves the list at once; its data stays reserved.** A new
  `KVCacheTenant` with the same name, or the same one from a backup, has another
  `metadata.uid` and needs an approval that names the deleted one.
- **A spec that is not valid changes nothing.** The list keeps what the last valid one
  asked for.

The list has a version that goes up with each change. The operator keeps it in the
ConfigMap `<cluster>-tenants` and copies it to etcd. The ConfigMap stays when the
`KVCacheCluster` is deleted, like the volumes with the sessions: it says whose they
are. Keep the two together, and delete them together. If it cannot be read, the
operator changes nothing and `IdentitiesPublished` says why.

**To restore something** (this ConfigMap, etcd, or volumes with sessions), stop the operator
first. When all is back, and before you start the operator again, run

```bash
kubectl patch configmap <cluster>-tenants --namespace <namespace> --type merge \
  -p '{"data":{"onlyListedFromStart":"no","nodesLetIn":"","volumesVersion":"'$(date +%s)'"}}'
```

Then every name that a tenant does not have at that moment needs a new approval. The operator
cannot see that old content came back into an object that kept its `uid`, and a copy of the
ConfigMap brings back the old values. `volumesVersion` only has to be higher than ever before.

**If the ConfigMap gets lost,** approvals for the old one do not count any more.

- etcd still has the list: the tenants keep their data.
- Both are lost: every tenant waits for a new approval.
- You have a backup: put it back with `kubectl replace --force`, which makes a new
  ConfigMap. It knows the owners of its time, but not the later ones. Look for those
  before you approve anything. **Do not edit old content into the existing ConfigMap.**
  It would keep its `uid`, and unless etcd has a newer version, the operator cannot notice.

Update the operator and the nodes together. An older node does not understand this
list and counts every request as `refused`. A newer node without a newer operator
counts `not_read`.

### What would change if the list counted

Unless you [turn it on](#let-in-only-whom-the-list-names), a node compares each request
with the list and refuses nothing. `kvcache_identity_check_requests` on its metrics port says what would happen if only
the list counted. It has the label `api` (`session` or `kv`) and:

| `result` | Meaning |
|---|---|
| `same` | It would get the same data |
| `refused` | It would be refused. The identity is not listed, or the request names neither the `tenantID` nor the `dataName` of its tenant |
| `cn_only` | It would be refused. The certificate has a SPIFFE ID that is not listed. Its `cn` is, but that does not count. Find out first whether this client should have access: its `spiffeID` may never have been approved, or you have just withdrawn it |
| `other_data` | The request would be served, but with other data. **The client would get no error.** The `dataName` is missing or wrong, or the request names the `tenantID` while the data has another name |
| `new_access` | It is refused today, and would be served. For the session API, this is a request that names the `tenantID` while the certificate has the `dataName`, or a certificate without a CN whose SPIFFE ID says no tenant |
| `still_refused` | It is refused today as well |
| `not_read` | The node has not read a list from etcd yet |

**The numbers belong to one list.** They start again at 0 when another version
arrives. `kvcache_identity_list_version` says which one they are about. The log of the
node says once for each list and difference which identity it is about (`identity
check`).

Zero differences can also mean that nobody called, or that no request was compared
(`not_read`). Only `same` says that a request was compared and would get what it gets today.
The numbers do not tell tenants apart, so they cannot show that each of them called.
For cached KV only `Lookup` and `Reserve` count, on the node that the client calls.
`Lookup` is compared by its `tenant_id_hash`, if it has one: that decides which data it reads.

Where only the list counts, the numbers go on, compared with what a node without that rule
would do. The log then says who is refused.

### How old the list of a node is

A node that has lost etcd does not learn who was withdrawn. Nor does it if etcd answers and
the operator is gone. With a limit it finds out:

```yaml
kind: KVCacheCluster
spec:
  tenantListMaxAgeSeconds: 900   # 10 to 86400; a change restarts the nodes
```

Each node then asks the operator, through etcd, whether its list is still the current one,
three times in this time, and every 10 seconds while it has no list that counts. The answer
counts from the moment when it first asked this question. The operator
gives one only after it has read the cluster, the record and all tenants from the API server.

- `kvcache_identity_list_age_seconds` is the time since the list was last known to be the
  current one, `+Inf` before the first answer. Up to about half of the limit is normal, and the
  time without an operator comes on top.
- **The limit is a choice between two risks.** It is how long somebody whom you have withdrawn
  can still get in at a node that is cut off. And it has to be longer than the time without an
  operator, by more than half.
- **With `OnlyListed` the default is 900.** A node asks every 5 minutes then, so it goes on for
  about 10 minutes without an operator, or for 5 if it has missed an answer before. That is for
  an operator with one replica whose machine is lost: by default, Kubernetes starts another one
  after about 6 minutes. If you want less, make that time shorter first, and measure it.
- **Without `OnlyListed` the limit is only measured.** With it, a node whose list is older
  than the limit lets nobody in. It answers `UNAVAILABLE`, also to those who are not on its
  list, because it does not know any better.
- The condition `TenantListCurrent` of the `KVCacheCluster` says whether each node has a list
  that counts, and which one does not. After a change of the limit it is only `True` again when
  every node goes by the new one.
- The limit is for what a node lets in from then on: new calls, the next part of a download,
  and the end of an upload. A write that was let in before may still finish later.

### Calls that you expect

The numbers only know who has called. A client that runs once a month is missing. So write
down the calls that have to work, and the operator works out what would happen to them:

```yaml
kind: KVCacheCluster
spec:
  expectedCalls:
    - api: session            # or kv, for Lookup and Reserve of cached KV
      cn: acme                # the names in the client certificate; spiffeIDs: [...] as well
    - api: session
      cn: old-job
      tenant: acme            # what the request names as the tenant, if it does
      accepted:               # it would be refused, and that is what you want
        result: refused
        recordID: 7ad2…       # these three from the report
        listVersion: 12
        callID: 3f9c…
```

- **The condition `ExpectedCallsKept`** of the `KVCacheCluster` is `True` if each of them
  would get what it gets today, or if you have accepted the result. The ConfigMap
  `<cluster>-expected-calls` has the result of each one, with the names in the table above
  and the data that it gets today and by the list.
- **You can accept `refused`, `cn_only` and `new_access`, not `other_data`.** Bind the data to
  the tenant, or take the identity away, so that the call is refused.
- **What you accept counts for one call and one version of the list.** After any change of the
  entry, or of the tenants, their identities or their data, look again.
- **`True` is not a permission to switch.** Nothing was measured: a node can have another
  version of the list, and a call that nobody wrote down is not in here.

**The condition `ExpectedCallsCompared`** says what the nodes found. Each process of a node
keeps every kind of call that it gets, compares it again with each new list, and reports that
to etcd: new ones within 10 seconds, and everything once a minute. The operator reads the
reports every 30 seconds. The condition is `False` for the first of these reasons that applies:

| Reason | What to do |
|---|---|
| `ResultsDiffer` | A node comes to another result than the operator. See `differ`. This is a bug: report it |
| `UnexpectedCalls` | Somebody makes calls that are not in `expectedCalls`. See `unexpected`, and add them. That does not accept what would happen to them. Until then they stay in the report, also in a new round. A `tenant` like `hash …` or `locator …` is what a request for cached KV had in place of a name |
| `CallsMissing` | A process has ended without a complete last report, or was cut off from etcd before another one took its name. See `missing` |
| `NotConfirmed` | A node has not reported with this version of the list. `nodes` says why |

Whoever can say that the processes under `missing` have ended starts a new round:

```yaml
spec:
  expectedCallsRound:
    number: 2                 # any other number than before
    reason: node 1 ran out of memory
    endedUpTo: 3              # the processes under `missing` up to this `no` have ended
```

Then every node has to report again, and the round before stays in the report under
`earlierRounds`. A process that reports on although you said that it has ended is missing
again. For each expected call, `seen` is `live` if a node has got it in this round and with
this list, and `earlier` if it only did before. An `earlier` one has a result as well, worked
out again from that call, but nobody has made it since.

**This covers only the processes that reported.** One that never reached etcd has left no
trace, whatever calls it has served. So `True` in both conditions is still no proof that no
other call exists.

### Let in only whom the list names

A node gives a client the data that the list says, whatever the certificate or the
request calls it, and refuses everybody else with `PERMISSION_DENIED`. **A new cluster does
this from the start.** So a client only gets in when there is a `KVCacheTenant` with its
identity and you have [approved that identity](#whose-data-it-is).

**An older cluster goes on as it is until you turn it on:**

```yaml
kind: KVCacheCluster
spec:
  tenantAccess:
    mode: OnlyListed          # or AnyCertificate: whoever has a certificate of the cluster's CA
    withoutExpectedCalls: no clients yet   # only if there is nobody whose calls you could list
```

**Without `tenantAccess` the nodes keep the mode that they have.** The ConfigMap
`<cluster>-tenants` has it under `nodesLetIn`, with the UID of the cluster. If neither that
nor the nodes tell it, only who is listed gets in. That is the case for

- a new cluster, also one with the name and the volumes of a deleted one. Nodes of the deleted
  one that are still there do not count. They are left as they are, and the new cluster gets its
  own [when they are gone](#a-cluster-with-the-name-of-a-deleted-one);
- a cluster that you restore from a backup: it has another UID. Write `mode: AnyCertificate`
  into the backup if everybody is to get in;
- an older cluster whose nodes were deleted before it got an operator with this record.

**Before you go back to an earlier operator, write the mode into the spec.** One that does not know
`nodesLetIn` restarts the nodes without a rule if there is none, and everybody with a certificate gets in.

**The operator restarts the nodes of an older cluster one by one, once nothing is missing:**

- `nixlBackend` is empty or `loopback`: other backends do not ask who connects;
- `EtcdAccessControl` is `True`, or you run etcd yourself. **Whoever can write to that etcd can
  write the list**, so protect it;
- `DataBound` and `IdentitiesPublished` are `True` for each tenant;
- `ExpectedCallsKept` and `ExpectedCallsCompared` are `True`, or `withoutExpectedCalls` says why not.

The last two are not asked of a cluster that has this mode from the start. **A new cluster gets
no nodes while one of the first two is missing** (`Held`): with `nixlBackend: tcp` or
`accessControl: Disabled` it has to have `mode: AnyCertificate`.
**The condition `OnlyListedTenants` says how far it is:**

| Reason | |
|---|---|
| `NotReady` | Something is missing; the message says what. The nodes go on with the old rule |
| `Switching` | Not all nodes have the new rule. **Until then, who connects to one of the others gets in as before, and what they store stays.** To keep them out from a certain moment on, cut off the clients first. Cached KV that one node would get from another can fail with `UNAVAILABLE` meanwhile |
| `AllNodes` | `True`: every node has said so, and Kubernetes runs no other |
| `Held` | Something is missing without which the nodes do not start or must not; the message says what. They keep the settings that they have, and a new cluster has no nodes yet. Also while `AgentStateVolumesOwned` is not `True` |

New differences do not bring the old rule back, and neither does `kubectl rollout undo`: the
operator then changes the nodes again. Taking `tenantAccess` out does not do it either. Only
`mode: AnyCertificate` does: the nodes restart one by one, and everybody with a certificate gets in.

**A node is ready once it has a list that counts,** also an empty one, and not ready any more
when its list is too old. So a rolling restart waits for each node, and without an operator it
stops at the first one. That node lets nobody in until the operator is back; the others go on
until their lists are too old. The Service of the nodes also has the addresses of those that
are not ready.

**Build the image of the nodes from the same version as the operator.** An older one says that it
is ready although it lets nobody in yet, and `TenantListCurrent` then says that the image is older.

#### A new cluster with this mode

If a cluster has this mode before it has any node, nobody can have stored
anything there under the `tenantID` of a new tenant. So **a tenant without a `dataName` gets
its data without an approval.** All else needs one as before: every identity, every other
`dataName`, and data that a deleted tenant had.

The operator settles this once, before it makes the nodes: the ConfigMap `<cluster>-tenants`
then has `onlyListedFromStart` with the UIDs of the cluster and of the ConfigMap. It says `no`
if there were nodes, volumes of nodes or a list already. It becomes `no` for good before the
nodes change to another mode, when the operator finds them without the flag, and before they
get [volumes of another cluster](#volumes-of-an-earlier-cluster).

From then on, who got their data this way keeps it, but `DataBound` is `False` with the reason
`NeedsApproval` until you approve it. Nodes that you have deleted or changed to the other mode
do not come back with this one before that.

#### From one tenant to another

**What one tenant had, another one gets only when no node can mix up the two.** Until then the
condition of the new one has the reason `WaitsForNodes` and the message says what for. To
withdraw something never waits.

| | The other tenant gets it when | |
|---|---|---|
| An identity | every node goes by a list in which nobody had it | takes some seconds |
| Data | every node was restarted since such a list | `kubectl rollout restart statefulset/<cluster>-nodes --namespace <namespace>` |

The restart is for writes that a node had let in before: one can be on its way for as long as
the process lives. While the nodes are switching to this mode, all of this waits.

- **After a change of the list, some calls for cached KV fail with `UNAVAILABLE` for a moment.**
  A node does not take a call from another one that let the client in by an older list. Try again.
- **Do not delete a Pod of a node by force** (`--force`), unless you know that its process has
  ended. Kubernetes then starts another one while the old one may still write.
- **After you restore etcd from a snapshot, restart the nodes.** The list in it can be older than
  the one that they have.
- **The certificate in `<cluster>-mtls` is for the nodes.** It has the SPIFFE ID
  `spiffe://<cluster>.<namespace>.kvcache/node/<cluster>`, and whoever has it can call a node as
  another node. Do not give it to clients.

Membership status (`.status.nodesActive` etc.) is sourced from the
in-cluster etcd's `/nodes/` prefix when reachable; the operator falls
back to the kvstore-node StatefulSet's `ReadyReplicas` when etcd is
slow / unreachable so a cold start still surfaces something useful.
The richer `joining / draining / unreachable` breakdown needs a
`state` field on the membership FSM keys (Phase H-5+).

The reconcile loop is GET → CREATE-if-absent → PATCH-on-drift, scoped
to the spec subset the operator owns. Child resources carry an
`OwnerReference` back to the parent CR so deletion cascades.

Still on the punch-list (Phase H-5+):
- cert-manager integration (`useCertManager: true` switch that emits
  Certificate CRs instead of synthesising key bytes locally).
- DaemonSet flavour for labelled GPU hosts.
- A `state` field in the membership FSM so the operator can split
  the `joining / draining / unreachable` counts (today: just
  `nodesActive`).

Phase H-4 landed:
- mTLS leaf rotation (~90-day validity, regenerated when <1/3 of
  the lifetime remains; CA stable across rotations).
  `.status.mtlsCertNotAfter` surfaces the next expiry. Reconcile
  rotates via a 6h RequeueAfter tick. The nodes read the mounted files
  every 30 seconds and use the new certificate for new connections, so
  they need no restart. Kubernetes updates the mounted files a minute or
  so after the Secret. Open connections go on with the old certificate.
- Operator-side `TenantPublisher` writes validated KVCacheTenant
  specs to `/kvcache/tenants/<cluster>/<tenant_id>` in the
  per-cluster etcd. Both `Validated` and `Published` conditions
  surface on `KVCacheTenant.status.conditions`. Reading them in
  kvstore-node and the CP is still to do.

## Cached KV

`spec.tier.dramBytes` is the memory of each node for finished entries, and
`pinnedBytes` the memory for entries that are being written. Each of those takes
`maxEntryBytes` (default `4Mi`), the largest entry a node accepts. A node does not
start, and its log says why, if `pinnedBytes` is not a multiple of `maxEntryBytes`,
or if the two take more than nine tenths of the memory that `nodeResources`, or the
machine, allows.

Older operators did not pass these sizes on, and the nodes kept at most 64 MiB. So
when you update the operator, it restarts the nodes one by one, and they then take
the memory that the `KVCacheCluster` names. If the first one does not start, the
others go on as they are. Check the sizes before the update.

## Access control in etcd

etcd holds the tenants, their identities and the list of nodes. A new etcd takes
connections over TLS only, and each client logs in as a user that can write its own
keys only:

| User | Reads | Writes |
|---|---|---|
| `node` | `/kvcache/` | `/kvcache/nodes/`, `/kvcache/sketches/`, `/kvcache/identity-checks/` |
| `control-plane` | `/kvcache/`, `/cp/leader/` | `/kvcache/nodes/`, `/kvcache/cluster/`, `/cp/leader/` |
| `kvctl` | `/kvcache/` | `/kvcache/drain/` |
| `agent` (for `kvagent`) | `/kvcache/cluster/` | nothing |
| `root` (the operator) | everything | everything, so it alone writes tenants and identities |

The passwords and the certificates are in the Secret `<cluster>-etcd-access`. A pod
gets its own password and the CA certificate, not the rest. Whoever can read Secrets
in the namespace has all of them.

The condition `EtcdAccessControl` says how far it is:

| Status, reason | Meaning |
|---|---|
| `True`, `Enforced` | on; the users and their rights were checked |
| `Unknown`, `NotVerified` | etcd is not ready, or the message says why the operator could not check it |
| `False`, `NotEnabled` | an etcd of an earlier operator, see below |
| `False`, `Replacing` | the etcd is being exchanged for an empty one |
| `False`, `NotOwned` | the etcd belongs to another owner |
| `False`, `Disabled` or `ExternalEtcd` | off in the spec, or `byoEtcd: true` |

An etcd starts without users, so for some seconds anyone who can reach it can write.
The operator turns authentication on and then drops everything that was written before.
Nodes and control plane register again by themselves. An operator that runs outside the
cluster cannot reach etcd and never gets this far: the condition stays `NotVerified`.

To use `kvctl` from your machine:

```bash
get() { kubectl -n <namespace> get secret <cluster>-etcd-access -o "jsonpath={.data.$1}" | base64 -d; }
(umask 077; get 'ca\.crt' > ca.crt; get 'kvctl\.password' > password)
kubectl -n <namespace> port-forward svc/<cluster>-etcd 2379 &
kvctl --etcd-endpoints https://localhost:2379 --etcd-ca ca.crt \
      --etcd-user kvctl --etcd-password-file password members
```

### Clusters of an earlier operator

Their etcd stays as it is when you update the operator, and nothing restarts. To give
it access control:

1. Update the images of the nodes and the control plane. Older ones cannot log in.
2. Set `spec.etcd.accessControl: Enabled`.
3. Wait: `kubectl wait --for=condition=EtcdAccessControl kvcachecluster/<cluster> --timeout=10m`

Do this when a restart is acceptable. The operator deletes the etcd StatefulSet and
creates one with empty volumes; the nodes and the control plane restart. Cached KV is
lost, as with any restart of a node. Agent sessions on a volume stay. The nodes do not
see each other until etcd is back, and then register again. The operator writes the
tenants again. Marks of `kvctl drain` are lost: set them again.

The old volumes `etcd-data-<cluster>-etcd-*` stay. Delete them when the condition is
`True`. `accessControl: Disabled` goes the other way, with the same consequences.

### If etcd refuses the password of root

Then the volumes of etcd are from another cluster, or someone changed the Secret.
Everything in this etcd can be written again, so start with an empty one: delete the
StatefulSet `<cluster>-etcd` and the claims `etcd-data-tls-<cluster>-etcd-*`. From
Kubernetes 1.27 on, the claims go with the StatefulSet.

## Agent session state

Each `kvstore-node` pod keeps agent session state (`agentstate.v1`) on its own
persistent volume. This is on by default and needs a default StorageClass, as
the in-cluster etcd does.

```yaml
spec:
  agentState:
    enabled: true            # false: in memory only, a pod restart erases it
    storageBytes: 10Gi       # per node; when it is full, session writes fail
    storageClassName: fast   # default: the cluster's default class
```

- It survives pod restarts, image upgrades and scaling down and up again.
- It is not replicated. A session exists only on the node that wrote it, so a
  client must keep using the same pod, for example
  `<cluster>-nodes-0.<cluster>-nodes.<namespace>.svc.cluster.local:7000`.
- Deleting the `KVCacheCluster` keeps the volumes. To erase the sessions, delete
  the `agent-state-<cluster>-nodes-*` PersistentVolumeClaims.
- The size and class are used when the StatefulSet is created. Later changes to
  them have no effect.

The `AgentStatePersistent` condition in `.status.conditions` tells whether the
state is on a volume.

### Volumes of an earlier cluster

A StatefulSet uses any claim that has the right name, so a new cluster could
open the sessions of a deleted one with the same name. To prevent this, every
claim records the UID of its cluster in the annotation
`kvcache.io/cluster-uid`. When a node would get a claim that records another
cluster, or has no record (for example one restored from a snapshot), the
operator does not start, add or update nodes. The condition
`AgentStateVolumesOwned` is then `False` and lists the claims with their UIDs.
Running nodes are left as they are, and lowering `nodeReplicas` still works.

To open such volumes, first make sure that they are the ones you want and that
nothing writes to them. Then name each one:

```yaml
spec:
  agentState:
    takeover:
      clusterUID: <metadata.uid of this KVCacheCluster>
      volumes:
        - claimUID: <metadata.uid of the PersistentVolumeClaim>
          fromClusterUID: <the UID it records; leave out if it has none>
          comparedWith:              # if this cluster has tenants, see below
            recordID: <metadata.uid of the ConfigMap <cluster>-tenants>
            listVersion: <the version of the list in it>
```

**A tenant of this cluster gets what is on the volume under the name of its data,** also if
that is from somebody else. With `comparedWith` you say for this volume that you have compared
the names on it with that version of the list, and that they are of the same tenants. Without
it the condition has the reason `TenantsNotCompared` and says what to add. Each volume needs its
own, also one that you add later, and a new one if the list has changed before a node has the
volume. Until then the claim has the annotation `kvcache.io/compared-with`, also if it already
records this cluster. If a name there is of somebody else, do not take the volume over: neither an approval
nor `comparedWith` keeps the two apart.

The operator writes to the ConfigMap `<cluster>-tenants` before it takes a volume over. If the
list has changed since it was compared, that fails and you are asked again. If not, approvals of
data that have had no effect until then [do not count any more](#whose-data-it-is).

The confirmation covers only these claims. It does not cover others of the same
source, a claim that replaces one of them, or a later cluster made from the same
manifest. A claim that another pod still mounts is not taken over.

To withdraw a pending confirmation, remove its entry from `takeover.volumes`
(or remove `takeover` for all pending claims). The operator checks the live
cluster before each ownership update and retries if it changed. The check and
the write to the claim are separate API requests: withdrawal cannot undo a
write already in flight or a completed transfer. Check the annotation on each
claim before retrying an interrupted takeover.

This prevents mistakes, not attacks: whoever can create pods in the namespace
can mount the volumes anyway. Kubernetes can also still restart a pod that
already belongs to the StatefulSet. Do not set the annotation by hand.

### A cluster with the name of a deleted one

Kubernetes removes what belongs to a deleted cluster a while after it. The operator does not use
or change these objects when they belong to another cluster, or to nobody. Meanwhile `Ready` is
`False` with the reason `NotOwned`, and the message names the object:

- `<cluster>-mtls` and `<cluster>-etcd-access`: no pod is started or changed. With the CA of the
  deleted cluster, whoever has a certificate from it would get into the new one under the same name.
- StatefulSets and pods of the deleted cluster: while one of them mounts these Secrets, the new
  cluster gets no Secrets and no pods. A pod mounts a Secret by its name, so an old one would have
  the new certificate and the new password of etcd a minute or so after they are made. A pod of
  your own that mounts one of them is not waited for, and gets the new one.

**If the object stays,** the message ends with a command that deletes it. First find out who needs
it, and save the sessions that are only in memory. The command names the UID and the version of
the object, so it does nothing if another object has the name by now, or if anything about this
one has changed, for example its owner. Kubernetes then answers `Conflict`. Read the message
again after half a minute, and check again whose the object is. Do not put in a newer version by
hand, and do not delete the object by its name. For a StatefulSet all of this is about the
StatefulSet itself and not about its pods, so look at those right before you delete it.

So a new cluster has a new CA, and its clients need new certificates. **To go on with a CA on
purpose,** for example after a restore, make this cluster the controller of the Secret. Then every
certificate from that CA counts here until it expires:

```bash
kubectl -n <namespace> patch secret <cluster>-mtls --type merge -p '{"metadata":{"ownerReferences":[
  {"apiVersion":"kvcache.io/v1alpha1","kind":"KVCacheCluster","name":"<cluster>",
   "uid":"<metadata.uid of the KVCacheCluster>","controller":true,"blockOwnerDeletion":true}]}}'
```

**An earlier operator did not wait.** If it made a cluster again while pods of the deleted one were
still running, those may have its credentials. A pod that was left behind with `--cascade=orphan`
may even be one of its nodes now, and an upgrade does not change that. A pod that is older than
its cluster is from the deleted one. A younger one can be, too, so also think of how the cluster
was made:

```bash
kubectl -n <namespace> get kvcachecluster <cluster> -o jsonpath='{.metadata.creationTimestamp}{"\n"}'
kubectl -n <namespace> get pods -l kvcache.io/cluster=<cluster> -o custom-columns=POD:.metadata.name,CREATED:.metadata.creationTimestamp
```

**Before you delete a pod of a deleted cluster, find out where its sessions are:**

```bash
kubectl -n <namespace> get pod <pod> -o jsonpath='{.spec.volumes[?(@.name=="agent-state")].persistentVolumeClaim.claimName}{"\n"}'
```

- It prints nothing: the sessions are only in the memory of this process, and are lost with it.
  Stop the clients and read out what you need before. `AgentStatePersistent` does not help here:
  it is about the StatefulSet, and this pod was not made from it.
- It prints a claim: the sessions stay on that volume. They are those of the deleted cluster, so
  [say whose they are](#volumes-of-an-earlier-cluster) before the new one uses them.

To renew the credentials, first delete the pods that are older than the cluster and wait until
they have ended. Meanwhile the operator makes no new Secret. The next steps interrupt the
service, and all clients need new certificates after them:

```bash
kubectl -n <namespace> delete secret <cluster>-mtls <cluster>-etcd-access
kubectl -n <namespace> delete statefulset <cluster>-etcd
kubectl -n <namespace> delete pvc etcd-data-tls-<cluster>-etcd-0      # one for each replica of etcd
kubectl -n <namespace> wait kvcachecluster/<cluster> --for=condition=EtcdAccessControl --timeout=5m
kubectl -n <namespace> rollout restart statefulset/<cluster>-nodes
```

The new etcd is empty, and the operator writes the tenants again. Sessions on the volumes of the
nodes stay. Sessions in memory, the cached KV and the marks of `kvctl drain` are lost.

### Clusters created by an older operator

Apply the new CRD before you start the new operator. Existing clusters keep
running, but their session state stays in memory: Kubernetes does not allow a
volume to be added to a StatefulSet. To add it, recreate the StatefulSet. First wait until the
new operator has written `nodesLetIn: AnyCertificate …` to the ConfigMap `<cluster>-tenants`.
Otherwise the new nodes [let in only whom the list names](#let-in-only-whom-the-list-names).

```bash
kubectl -n <namespace> delete statefulset <cluster>-nodes
```

The operator creates it again with the volume. All nodes restart at once, and
the sessions they hold in memory are erased, as with any restart. Do not use
`--cascade=orphan`: Kubernetes cannot add the volume to the pods that stay, so
they would keep running without it.

A StatefulSet that has the volume but no record of its cluster is left as it is
until you delete it with the command that `AgentStateVolumesOwned` shows. Its
volumes are kept; confirm them as described above.

## Build & test

```bash
cd src/operator
go build ./...
go test ./internal/controller -v
```

The controller tests run against the controller-runtime fake
client — no kube-apiserver or kind cluster required, ~3 seconds end
to end.

### Opt-in kind e2e

A separate, slower test suite (`src/operator/test/e2e/`, build tag
`e2e`) brings up a real kind cluster, applies the CRDs, runs the
operator in-process against the kind apiserver, and asserts:

- the eight-resource fan-out (SA / ConfigMap / nodes-Svc / nodes-STS
  + etcd-Svc / etcd-STS + cp-Svc / cp-STS) actually appears on a real
  apiserver;
- foreground cascade deletion through K8s' garbage collector removes
  child StatefulSets when the parent CR goes away — a path the fake
  client can't simulate.

Two flavours of the e2e:

* **Object-shape only** (`make e2e-operator`, ~45s): pods land in
  `ImagePullBackOff` because no image is loaded. We only assert
  the operator emitted the eight expected K8s objects with the
  right spec + OwnerReferences. Good for CR-schema / RBAC / GC
  regression coverage.

* **Workload-Ready** (`make e2e-operator-workload`, ~3-5 min cold):
  builds the kvstore-node container image from the multi-stage
  Dockerfile (`src/deploy/docker/Dockerfile.kvstore-node`), loads
  it into kind, and the e2e suite additionally waits for the
  StatefulSet's `ReadyReplicas` to hit the desired count. That
  validates the L-1 `NodeRuntime` (TCP readiness probe) + M-1
  `NodeData` gRPC server actually come up inside a real pod, not
  just under gtest.

```bash
make e2e-operator           # quick path
make e2e-operator-workload  # full path; needs docker + kind
```

## Try it out

```bash
# 1. Apply the CRDs.
kubectl apply -f config/crd/

# 2. Start the operator outside the cluster. The Helm chart runs it inside.
#    From outside it cannot reach etcd: no access control, no tenants.
go run ./cmd/manager

# 3. Create a cluster CR.
kubectl apply -f - <<'YAML'
apiVersion: kvcache.io/v1alpha1
kind: KVCacheCluster
metadata:
  name: demo
  namespace: kvcache
spec:
  nodeReplicas: 3
  image: ghcr.io/stephen-pu/kvcache:dev
  # Only because this operator cannot reach etcd: without a list of tenants the
  # nodes would let nobody in and never be ready.
  tenantAccess: {mode: AnyCertificate}
  tier:
    pinnedBytes: 8Gi          # entries that are being written
    dramBytes:   96Gi         # finished entries
    maxEntryBytes: 64Mi       # the largest entry; pinnedBytes is a multiple of it
    nvmePath:    /var/lib/kvcache/nvme.bin
    nvmeBytes:   1Ti
YAML

# 4. Watch the StatefulSet roll up.
kubectl -n kvcache get sts demo-nodes -w
```

`nixlBackend` gives the nodes a second way to the cached KV, next to gRPC:
`loopback` (none, also the default), `tcp` (no authentication, no encryption) or
`ucx` (needs a node image that is built with it; others exit). Until now the
nodes did not get this setting. A cluster that has `tcp` there will use it after
an upgrade of the operator, and its nodes restart, so remove it if you do not need
it. `gdr`, `gds` and `nvlink`, which never existed in the node, are not accepted
any more: remove them before the upgrade.
