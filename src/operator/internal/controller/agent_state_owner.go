// Who may open a volume with agent session state.
//
// The volumes outlive their cluster, and a StatefulSet uses any claim that has
// the right name. A new cluster with the name of an old one would therefore
// serve, and append to, the old sessions. The same goes for a claim that
// someone restored from a snapshot. So every claim records its cluster, and
// the nodes are started only on claims of their own.
//
// This prevents mistakes, not attacks: whoever can create pods in the
// namespace can mount the volumes anyway. It also cannot stop Kubernetes from
// restarting a pod that is already part of the StatefulSet.
package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const (
	// On claims and on the claim template: metadata.uid of the KVCacheCluster.
	clusterUIDAnnotation = "kvcache.io/cluster-uid"
	// On a claim that was taken over, until a node has it: <record>/<version> of the list of
	// tenants that counted then.
	comparedAnnotation = "kvcache.io/compared-with"

	conditionVolumesOwned = "AgentStateVolumesOwned"
	conditionControlPlane = "ControlPlaneReady"

	// Nothing wakes the operator up when a claim or pod is deleted.
	heldRequeueInterval = 30 * time.Second

	maxVolumesInMessage = 20
)

var errTakeoverChanged = errors.New("cluster changed during volume takeover")

// ownAgentStateVolumes checks the volumes of all nodes that the spec asks for,
// and records the confirmed ones for this cluster. Unless it returns True, the
// caller must not create or grow the StatefulSet, nor restart its pods.
// `live` is nil when there is no StatefulSet. `tenants` says who has which data.
func (r *KVCacheClusterReconciler) ownAgentStateVolumes(
	ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet, tenants *corev1.ConfigMap,
) (metav1.Condition, error) {
	c := metav1.Condition{Type: conditionVolumesOwned, Status: metav1.ConditionFalse}
	name := childName(cluster.Name, "nodes")

	if !createdFor(live, cluster) {
		c.Reason = "StatefulSetNeedsRecreation"
		pods, err := r.podsInMemory(ctx, cluster, live)
		if err != nil {
			return c, err
		}
		c.Message = fmt.Sprintf("StatefulSet %s has no record that it was created for this KVCacheCluster (%s) "+
			"and is left as it is. Deleting it stops its nodes and keeps their volumes, which then need to be "+
			"confirmed. %sIf it does not go away by itself, %s",
			name, cluster.UID, losesSessions(pods), deleteAsSeen("StatefulSet", live))
		return c, nil
	}

	var list corev1.PersistentVolumeClaimList
	if err := r.reader().List(ctx, &list, client.InNamespace(cluster.Namespace)); err != nil {
		return c, err
	}
	claims := map[string]*corev1.PersistentVolumeClaim{}
	for i := range list.Items {
		claims[list.Items[i].Name] = &list.Items[i]
	}

	var confirmed []*corev1.PersistentVolumeClaim
	compared := map[string]*kvcachev1alpha1.TenantListVersion{} // by the name of the claim
	var open []string
	for i := int32(0); i < cluster.Spec.NodeReplicas; i++ {
		claim := claims[fmt.Sprintf("%s-%s-%d", agentStateVolume, name, i)]
		if claim == nil {
			continue // the StatefulSet creates it from the template, with the record
		}
		owner := types.UID(claim.Annotations[clusterUIDAnnotation])
		if owner != "" && owner == cluster.UID {
			with, waits := claim.Annotations[comparedAnnotation]
			if waits && live != nil && live.Spec.Replicas != nil && i < *live.Spec.Replicas {
				delete(claim.Annotations, comparedAnnotation)
				if err := r.Update(ctx, claim); err != nil {
					return c, fmt.Errorf("record that a node has %s: %w", claim.Name, err)
				}
			} else if waits { // the operator was interrupted, or there are fewer nodes again
				compared[claim.Name] = parseListVersion(with)
				if entry := takeoverOf(cluster, claim.UID, nil); entry != nil {
					compared[claim.Name] = entry.ComparedWith
				}
			}
			continue
		}
		entry := takeoverOf(cluster, claim.UID, &owner)
		if entry == nil {
			open = append(open, describeClaim(claim, owner))
			continue
		}
		user, err := r.foreignUser(ctx, claim, live)
		if err != nil {
			return c, err
		}
		if user != "" {
			open = append(open, fmt.Sprintf("%s (confirmed, but pod %s still uses it)", claim.Name, user))
			continue
		}
		confirmed = append(confirmed, claim)
		compared[claim.Name] = entry.ComparedWith
	}

	if len(open) > 0 {
		c.Reason = "VolumesNeedConfirmation"
		if n := len(open) - maxVolumesInMessage; n > 0 {
			open = append(open[:maxVolumesInMessage], fmt.Sprintf("and %d more", n))
		}
		c.Message = fmt.Sprintf("nodes are not started, added or updated, because these volumes may hold "+
			"sessions of another cluster: %s. To open them, list them in spec.agentState.takeover with "+
			"clusterUID %s. To start without them, delete the claims, which erases their data",
			strings.Join(open, "; "), cluster.UID)
		if live != nil {
			c.Message += fmt.Sprintf(". To stop the running nodes, run: kubectl -n %s scale statefulset %s --replicas=0",
				cluster.Namespace, name)
		}
		return c, nil
	}

	var now kvcachev1alpha1.TenantListVersion
	if len(compared) > 0 {
		var why string
		var err error
		tenants, now, why, err = r.notCompared(ctx, cluster, live, tenants, compared)
		if err != nil {
			return c, err
		}
		if why != "" {
			c.Reason, c.Message = "TenantsNotCompared", "nodes are not started, added or updated: "+why
			return c, nil
		}
	}

	// Record them only once every volume is clear. If this is interrupted, the
	// next reconcile finds some recorded and goes on with the rest. The update
	// fails if the claim was changed or replaced since it was read.
	for i, claim := range confirmed {
		// Pod and claim reads bypass the cache, but the takeover request
		// may be stale. Check again before each write: the request can
		// also be withdrawn partway through a batch.
		var current kvcachev1alpha1.KVCacheCluster
		if err := r.reader().Get(ctx, client.ObjectKeyFromObject(cluster), &current); err != nil {
			return c, err
		}
		if current.UID != cluster.UID || current.ResourceVersion != cluster.ResourceVersion ||
			!current.DeletionTimestamp.IsZero() {
			return c, errTakeoverChanged
		}
		if i == 0 {
			if _, err := otherVolumes(ctx, r.Client, tenants, 0, confirmed...); err != nil {
				return c, err
			}
		}
		if claim.Annotations == nil {
			claim.Annotations = map[string]string{}
		}
		claim.Annotations[clusterUIDAnnotation] = string(cluster.UID)
		claim.Annotations[comparedAnnotation] = fmt.Sprintf("%s/%d", now.RecordID, now.ListVersion)
		if err := r.Update(ctx, claim); err != nil {
			return c, fmt.Errorf("record the owner of %s: %w", claim.Name, err)
		}
	}
	c.Status = metav1.ConditionTrue
	c.Reason = "Verified"
	c.Message = "all volumes belong to this cluster"
	return c, nil
}

// createdFor reports whether the StatefulSet makes claims that record this
// cluster. True when there is none.
func createdFor(live *appsv1.StatefulSet, cluster *kvcachev1alpha1.KVCacheCluster) bool {
	if live == nil {
		return true
	}
	for _, t := range live.Spec.VolumeClaimTemplates {
		if t.Name == agentStateVolume {
			return types.UID(t.Annotations[clusterUIDAnnotation]) == cluster.UID
		}
	}
	return false
}

// takeoverOf returns the entry for this claim, or nil. Once the claim is ours, it does not
// say any more whose it was, and `from` is nil.
func takeoverOf(cluster *kvcachev1alpha1.KVCacheCluster, claim types.UID, from *types.UID) *kvcachev1alpha1.AgentStateVolume {
	s := cluster.Spec.AgentState
	if s == nil || s.Takeover == nil || s.Takeover.ClusterUID != cluster.UID {
		return nil
	}
	for i, v := range s.Takeover.Volumes {
		if v.ClaimUID == claim && (from == nil || v.FromClusterUID == *from) {
			return &s.Takeover.Volumes[i]
		}
	}
	return nil
}

// foreignUser returns a pod that mounts the claim and is not a node of this
// cluster, or "".
func (r *KVCacheClusterReconciler) foreignUser(
	ctx context.Context, claim *corev1.PersistentVolumeClaim, live *appsv1.StatefulSet) (string, error) {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(claim.Namespace)); err != nil {
		return "", err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		if live != nil && metav1.IsControlledBy(p, live) {
			continue
		}
		for _, v := range p.Spec.Volumes {
			if v.PersistentVolumeClaim != nil && v.PersistentVolumeClaim.ClaimName == claim.Name {
				return p.Name, nil
			}
		}
	}
	return "", nil
}

// describeClaim gives the values for spec.agentState.takeover, and what helps
// to find out where the data comes from.
func describeClaim(claim *corev1.PersistentVolumeClaim, owner types.UID) string {
	from := "no record of its cluster"
	if owner != "" {
		from = "fromClusterUID " + string(owner)
	}
	s := fmt.Sprintf("%s (claimUID %s, %s, created %s", claim.Name, claim.UID, from,
		claim.CreationTimestamp.UTC().Format(time.RFC3339))
	if d := claim.Spec.DataSourceRef; d != nil {
		s += fmt.Sprintf(", restored from %s/%s", d.Kind, d.Name)
	} else if d := claim.Spec.DataSource; d != nil {
		s += fmt.Sprintf(", restored from %s/%s", d.Kind, d.Name)
	}
	return s + ")"
}

// reader bypasses the cache: a claim that the cache does not know yet would
// look like a new, empty volume.
func (r *KVCacheClusterReconciler) reader() client.Reader {
	if r.APIReader != nil {
		return r.APIReader
	}
	return r.Client
}

// shrinkNodes applies a lower replica count and nothing else.
func (r *KVCacheClusterReconciler) shrinkNodes(
	ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet) error {
	if live == nil || !createdFor(live, cluster) ||
		live.Spec.Replicas == nil || *live.Spec.Replicas <= cluster.Spec.NodeReplicas {
		return nil
	}
	live.Spec.Replicas = &cluster.Spec.NodeReplicas
	return r.Update(ctx, live)
}
