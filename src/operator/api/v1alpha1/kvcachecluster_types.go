// LLD §8.2 — KVCacheCluster CRD types.
package v1alpha1

import (
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
)

// KVCacheClusterSpec declares one logical cluster.
type KVCacheClusterSpec struct {
	// Number of kvstore-node replicas (DaemonSet on labeled GPU hosts).
	// +kubebuilder:validation:Minimum=1
	NodeReplicas int32 `json:"nodeReplicas"`

	// Image used for kvstore-node and kvagent.
	Image string `json:"image"`

	// Tier capacities — apply per node.
	Tier TierSpec `json:"tier"`

	// A second way to the cached KV, next to gRPC. "loopback", also the default:
	// none. "tcp" has no authentication and no encryption. "ucx" (RDMA) needs a
	// node image that is built with it.
	// +kubebuilder:validation:Enum=loopback;tcp;ucx
	NixlBackend string `json:"nixlBackend,omitempty"`

	// Bring-your-own etcd. When false (default) the operator creates an
	// internal 3-replica etcd StatefulSet (LLD §7.2).
	ByoEtcd       bool     `json:"byoEtcd,omitempty"`
	EtcdEndpoints []string `json:"etcdEndpoints,omitempty"`

	// Tunables for the in-cluster etcd StatefulSet emitted when
	// `byoEtcd: false`. All fields have sensible defaults.
	Etcd *EtcdSpec `json:"etcd,omitempty"`

	// Tunables for the in-cluster control-plane StatefulSet.
	ControlPlane *ControlPlaneSpec `json:"controlPlane,omitempty"`

	// Cold-storage binding for the T4 cold tier (pluggable multi-cloud UFS).
	ColdStorageBinding *ColdStorageBinding `json:"coldStorageBinding,omitempty"`

	// Where the nodes keep agent session state (agentstate.v1).
	// Default: on one persistent volume per node.
	AgentState *AgentStateSpec `json:"agentState,omitempty"`

	// Which tenants may have which data. None has any without an approval.
	TenantData *TenantDataSpec `json:"tenantData,omitempty"`

	// Which identities may act for which tenant. An identity counts for as long as
	// it is here and in allowedIdentities of the tenant.
	TenantIdentities []TenantIdentityApproval `json:"tenantIdentities,omitempty"`

	// Whom the nodes let in. Default: OnlyListed in a new cluster; the nodes of any
	// other keep the mode that they have.
	TenantAccess *TenantAccessSpec `json:"tenantAccess,omitempty"`

	// How long a node goes by its list of tenants after the operator last said that
	// it is the current one. Default: 900 with OnlyListed, otherwise for good. Without
	// OnlyListed the nodes only measure the age (kvcache_identity_list_age_seconds). A
	// change restarts them.
	// +kubebuilder:validation:Minimum=10
	// +kubebuilder:validation:Maximum=86400
	TenantListMaxAgeSeconds *int32 `json:"tenantListMaxAgeSeconds,omitempty"`

	// The calls that clients of this cluster make. The condition ExpectedCallsKept and
	// the ConfigMap <cluster>-expected-calls say what would happen to them if only the
	// list of tenants counted.
	// +kubebuilder:validation:MaxItems=500
	ExpectedCalls []ExpectedCall `json:"expectedCalls,omitempty"`
	// A change of the number starts to collect the reports of the nodes anew. The
	// condition ExpectedCallsCompared is about them.
	ExpectedCallsRound *ExpectedCallsRound `json:"expectedCallsRound,omitempty"`

	// Extra resource requests / limits applied to node pods.
	NodeResources corev1.ResourceRequirements `json:"nodeResources,omitempty"`
}

// Modes of TenantAccessSpec.
const (
	AnyCertificate = "AnyCertificate"
	OnlyListed     = "OnlyListed"
)

// TenantAccessSpec says whom the nodes let in. A change restarts them one by one.
type TenantAccessSpec struct {
	// AnyCertificate: whoever has a certificate from the CA of the cluster, for the
	// tenant that the certificate names. OnlyListed: only whom the list of tenants
	// names. The condition OnlyListedTenants says how far that is.
	// +kubebuilder:validation:Enum=AnyCertificate;OnlyListed
	Mode string `json:"mode"`
	// The nodes of a cluster that has run without OnlyListed change to it when
	// ExpectedCallsKept and ExpectedCallsCompared are true. If there is nobody whose
	// calls could be listed, write here why, and they do not wait for that.
	WithoutExpectedCalls string `json:"withoutExpectedCalls,omitempty"`
}

// AgentStateSpec configures the volume for agent session state: conversation
// items, checkpoints and workspace blobs.
//
// The size and class are used when the node StatefulSet is created. Kubernetes
// does not allow them to be changed there afterwards.
type AgentStateSpec struct {
	// Keep the state on a volume. Default: true. With false it is in memory
	// only and a pod restart erases it.
	Enabled *bool `json:"enabled,omitempty"`
	// Per-node volume size. Default: "10Gi". When it is full, session writes
	// fail.
	StorageBytes string `json:"storageBytes,omitempty"`
	// StorageClass of the volumes. Default: the default class of the
	// Kubernetes cluster.
	StorageClassName *string `json:"storageClassName,omitempty"`
	// Confirms that this cluster may open existing volumes that it did not
	// create. Without it the nodes are not started on such volumes.
	Takeover *AgentStateTakeover `json:"takeover,omitempty"`
}

// AgentStateTakeover names the volumes one by one, so that it covers neither
// other volumes of the same source nor a later cluster of the same name.
type AgentStateTakeover struct {
	// metadata.uid of this KVCacheCluster.
	ClusterUID types.UID          `json:"clusterUID"`
	Volumes    []AgentStateVolume `json:"volumes"`
}

type AgentStateVolume struct {
	// metadata.uid of the PersistentVolumeClaim.
	ClaimUID types.UID `json:"claimUID"`
	// The KVCacheCluster that the claim is recorded for. Empty when the claim
	// has no such record.
	FromClusterUID types.UID `json:"fromClusterUID,omitempty"`
	// A tenant reads what is on the volume under the name of its data. So this is
	// needed when the cluster has tenants, and again after a change of their list.
	ComparedWith *TenantListVersion `json:"comparedWith,omitempty"`
}

// TenantListVersion names a version of the list of tenants.
type TenantListVersion struct {
	// metadata.uid of the ConfigMap <cluster>-tenants.
	RecordID    string `json:"recordID"`
	ListVersion int64  `json:"listVersion"`
}

// TenantDataSpec is about who owns stored data. It is here and not in the
// KVCacheTenant, so that a tenant can ask for data but not grant it to itself.
type TenantDataSpec struct {
	// An approval counts once, when the tenant gets the data. Removing it later
	// takes nothing away.
	Approvals []TenantDataApproval `json:"approvals,omitempty"`
}

// TenantDataApproval lets one KVCacheTenant have the data with one name. The
// condition DataBound of the tenant shows the values. All of them must match.
type TenantDataApproval struct {
	// spec.dataName of the tenant, or its tenantID in lower case if it names none.
	DataName string `json:"dataName"`
	// metadata.uid of the KVCacheTenant.
	TenantUID types.UID `json:"tenantUID"`
	// The deleted tenant, or the one with another name for its data now, that had
	// this data before. Empty if the operator knows of none.
	FromTenantUID types.UID `json:"fromTenantUID,omitempty"`
	// The version of the list of tenants since which that one does not have it.
	FreeSince int64 `json:"freeSince,omitempty"`
	// metadata.uid of the ConfigMap <cluster>-tenants, the record of who owns
	// what. If it gets lost, the approvals do not count for the next one.
	RecordID string `json:"recordID"`
	// Goes up when volumes of another cluster are taken over: they can have data with
	// this name. So an approval from before that does not count any more, unless the
	// tenant has the data already.
	VolumesVersion int64 `json:"volumesVersion,omitempty"`
}

// TenantIdentityApproval is an entry of allowedIdentities, all of it, with the
// tenant that it is approved for. It has a spiffeID or a cn, not both.
type TenantIdentityApproval struct {
	// metadata.uid of the KVCacheTenant.
	TenantUID      types.UID `json:"tenantUID"`
	TenantIdentity `json:",inline"`
}

// ExpectedCall is what a node looks at when it decides about a call.
type ExpectedCall struct {
	// "session": agentstate.v1. "kv": Lookup and Reserve of cached KV.
	// +kubebuilder:validation:Enum=session;kv
	API string `json:"api"`
	// Of the client certificate. SPIFFE IDs in the order that they have there.
	CN        string   `json:"cn,omitempty"`
	SpiffeIDs []string `json:"spiffeIDs,omitempty"`
	// The tenant that the request names. Empty if it names none.
	Tenant string `json:"tenant,omitempty"`
	// Says that the result is what you want, if this call would not get what it gets
	// today.
	Accepted *AcceptedResult `json:"accepted,omitempty"`
}

// ExpectedCallsRound is a time in which every node reports the calls that it sees.
type ExpectedCallsRound struct {
	Number int64 `json:"number"`
	// Why the round before is not enough.
	Reason string `json:"reason"`
	// Says that the processes under `missing` in the report, up to this `no`, have
	// ended. Otherwise they stay there: nobody knows whether they still take calls.
	EndedUpTo int64 `json:"endedUpTo,omitempty"`
}

// AcceptedResult counts for one call and one version of the list. That a call would get other data
// cannot be accepted.
type AcceptedResult struct {
	// +kubebuilder:validation:Enum=refused;cn_only;new_access
	Result string `json:"result"`
	// metadata.uid of the ConfigMap <cluster>-tenants, and the version of its list.
	RecordID    string `json:"recordID"`
	ListVersion int64  `json:"listVersion"`
	// From the report. Another call in the place of this one is not accepted.
	CallID string `json:"callID"`
}

// EtcdSpec configures the in-cluster etcd StatefulSet. Only honoured
// when `KVCacheClusterSpec.ByoEtcd == false`.
type EtcdSpec struct {
	// Image. Default: "quay.io/coreos/etcd:v3.5.13".
	Image string `json:"image,omitempty"`
	// Replicas. Default: 3 (production etcd minimum for quorum).
	// +kubebuilder:validation:Minimum=1
	Replicas int32 `json:"replicas,omitempty"`
	// Per-replica storage size (e.g. "10Gi"). Default: "10Gi".
	StorageBytes string `json:"storageBytes,omitempty"`
	// AccessControl makes etcd accept only the cluster's own components, each
	// with rights for its own keys. Without a value a new etcd has it, and one
	// that is already there stays as it is. Changing it replaces etcd by an
	// empty one.
	// +kubebuilder:validation:Enum=Enabled;Disabled
	AccessControl string `json:"accessControl,omitempty"`
}

// ControlPlaneSpec configures the in-cluster control-plane StatefulSet.
type ControlPlaneSpec struct {
	// Image of the control plane. Without it no control plane is made: the
	// node image does not contain one. An existing one keeps its image.
	Image string `json:"image,omitempty"`
	// Replicas. Default: 3 for HA via etcd leader election.
	// +kubebuilder:validation:Minimum=1
	Replicas int32 `json:"replicas,omitempty"`
}

type TierSpec struct {
	PinnedBytes  string `json:"pinnedBytes"`            // e.g. "32Gi"
	DramBytes    string `json:"dramBytes"`              // e.g. "128Gi"
	// The largest cached entry. PinnedBytes must be a multiple of it. Default: "4Mi".
	MaxEntryBytes string `json:"maxEntryBytes,omitempty"`
	NvmePath     string `json:"nvmePath,omitempty"`     // e.g. "/var/lib/kvcache/nvme.bin"
	NvmeBytes    string `json:"nvmeBytes,omitempty"`    // e.g. "1Ti"
	EnableCold   bool   `json:"enableCold,omitempty"`
}

type ColdStorageBinding struct {
	// Mount path of the FUSE-mounted UFS on each node host.
	MountPath string `json:"mountPath"`
	// Subdirectory under the mount for KV cold-tier data.
	Subdir string `json:"subdir,omitempty"`
}

// KVCacheClusterStatus is reported by the operator.
type KVCacheClusterStatus struct {
	// Conditions follow the standard meta.Condition convention.
	Conditions []metav1.Condition `json:"conditions,omitempty"`
	// Counts of nodes in each membership state.
	NodesActive      int32 `json:"nodesActive"`
	NodesJoining     int32 `json:"nodesJoining"`
	NodesUnreachable int32 `json:"nodesUnreachable"`
	NodesDraining    int32 `json:"nodesDraining"`
	// NotAfter timestamp of the currently-issued mTLS leaf certificate
	// (Phase H-4). When unset, no Secret has been issued yet. The
	// rotation reconciler regenerates the leaf when this drops below
	// `RotationFraction` of the configured lifetime.
	MtlsCertNotAfter *metav1.Time `json:"mtlsCertNotAfter,omitempty"`
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:printcolumn:name="Node Replicas",type="integer",JSONPath=".spec.nodeReplicas"
// +kubebuilder:printcolumn:name="Active",type="integer",JSONPath=".status.nodesActive"
// +kubebuilder:printcolumn:name="Age",type="date",JSONPath=".metadata.creationTimestamp"
type KVCacheCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   KVCacheClusterSpec   `json:"spec,omitempty"`
	Status KVCacheClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type KVCacheClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []KVCacheCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&KVCacheCluster{}, &KVCacheClusterList{})
}
