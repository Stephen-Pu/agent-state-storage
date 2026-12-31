package controller

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// The record says who owns which data (tenant_list.go), and whether the nodes have let in
// only whom the list names from the start. Then nobody can have stored anything under the
// ID of a new tenant, and that name needs no approval.
//
// This is settled once, before there is a node, and can only be lost later: before a node
// starts with the old rule, or with a volume of another cluster. The list is written to the
// same object, so one that was worked out before does not get in any more. Who already has
// such a name keeps it, but nodes do not change back to OnlyListed until it is approved.

//
// It also counts the takeovers of volumes from other clusters. An approval of data and a
// takeover can each be right and still not fit together: the volume can have that data, of
// somebody else. Both go through this object, so one of them is first, and the other one
// finds that and has to be confirmed again.

const (
	// The mode that the nodes have or get next, and the UID of the cluster: another one of
	// the same name finds this record too.
	modeKey = "nodesLetIn"

	fromStartKey = "onlyListedFromStart"
	notStarted   = "no"

	volumesVersionKey = "volumesVersion"
	// All that were taken over, one in a line: the name of the claim and its UID. It gets
	// there together with the version, so nobody can see the one without the other.
	takenOverKey = "volumesTakenOver"
)

// volumesTakenOver returns the names of the claims.
func volumesTakenOver(record *corev1.ConfigMap) (names []string) {
	for _, line := range strings.Split(record.Data[takenOverKey], "\n") {
		if name, _, _ := strings.Cut(line, " "); name != "" && !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	return names
}

// volumesVersion is 0 as long as nothing was taken over.
func volumesVersion(record *corev1.ConfigMap) (int64, error) {
	s := record.Data[volumesVersionKey]
	if s == "" {
		return 0, nil
	}
	n, err := strconv.ParseInt(s, 10, 64)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("ConfigMap %s: %s is %q, not a number", record.Name, volumesVersionKey, s)
	}
	return n, nil
}

// otherVolumes writes down that there can be data now that no approval knew, before that is
// so. The version is higher than `least`, and `claims` are those that come now, if that is
// known. It fails if the record, like the list in it, was changed since it was read.
func otherVolumes(ctx context.Context, c client.Client, record *corev1.ConfigMap, least int64,
	claims ...*corev1.PersistentVolumeClaim) (*corev1.ConfigMap, error) {
	version, err := volumesVersion(record)
	if err != nil {
		return record, err
	}
	values := map[string]string{fromStartKey: notStarted, volumesVersionKey: strconv.FormatInt(max(version, least)+1, 10)}
	for _, claim := range claims {
		all, line := cmp.Or(values[takenOverKey], record.Data[takenOverKey]), claim.Name+" "+string(claim.UID)+"\n"
		if !strings.Contains(all, line) { // it is there if the operator was interrupted
			all += line
		}
		values[takenOverKey] = all
	}
	return changeRecord(ctx, c, record, values)
}

func modeOf(cluster *kvcachev1alpha1.KVCacheCluster, mode string) string {
	return mode + " " + string(cluster.UID)
}

// writeMode comes before the change of the nodes: a spec without a mode means this one.
func writeMode(ctx context.Context, c client.Client, record *corev1.ConfigMap, cluster *kvcachev1alpha1.KVCacheCluster,
	onlyListed bool) (*corev1.ConfigMap, error) {
	mode := modeOf(cluster, kvcachev1alpha1.AnyCertificate)
	if onlyListed {
		mode = modeOf(cluster, kvcachev1alpha1.OnlyListed)
	}
	if record.Data[modeKey] == mode {
		return record, nil
	}
	return changeRecord(ctx, c, record, map[string]string{modeKey: mode})
}

// currentMode is the mode of the nodes, as modeKey has it. Where the record does not know
// it, the nodes that are there keep theirs. Without any, only who is listed gets in, unless
// the spec says otherwise. The record alone does not let everybody in where there are nodes
// that do not: it can be from a backup. One from an operator that did not write the mode
// does not say of which cluster it is.
func currentMode(ctx context.Context, reader client.Reader, cluster *kvcachev1alpha1.KVCacheCluster,
	record *corev1.ConfigMap) (string, error) {
	onlyListed, anybody := modeOf(cluster, kvcachev1alpha1.OnlyListed), modeOf(cluster, kvcachev1alpha1.AnyCertificate)
	was := record.Data[modeKey]
	asked := cluster.Spec.TenantAccess
	if was == onlyListed || was == anybody && asked != nil {
		return was, nil
	}
	live, err := nodesOfCluster(ctx, reader, cluster)
	if err != nil {
		return "", err
	}
	switch {
	case live != nil && (isOnlyListed(live) || live.Annotations[onlyListedAnnotation] != ""):
		return onlyListed, nil
	case live != nil || was == anybody:
		return anybody, nil
	case asked != nil:
		return modeOf(cluster, asked.Mode), nil
	}
	return onlyListed, nil
}

func isFromStart(record *corev1.ConfigMap, cluster *kvcachev1alpha1.KVCacheCluster) bool {
	return record.UID != "" && cluster.UID != "" && record.Data[fromStartKey] == fromStart(record, cluster)
}

// fromStart does not fit another record, like one from a backup, nor another cluster.
func fromStart(record *corev1.ConfigMap, cluster *kvcachev1alpha1.KVCacheCluster) string {
	return string(cluster.UID) + "/" + string(record.UID)
}

// ensureTenantRecord returns the record, and makes one without a list if there is none: the
// approvals have to name its uid. Both controllers call it. The one that makes the nodes
// does so before it makes them, so whoever is first finds the same.
func ensureTenantRecord(ctx context.Context, c client.Client, reader client.Reader,
	cluster *kvcachev1alpha1.KVCacheCluster) (*corev1.ConfigMap, error) {
	record := &corev1.ConfigMap{}
	err := reader.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: TenantListRecordName(cluster.Name)}, record)
	if apierrors.IsNotFound(err) {
		record = &corev1.ConfigMap{ObjectMeta: childObjectMeta(cluster, "tenants")}
		record.Annotations = map[string]string{aboutAnnotation: "Says which tenant owns which data of this cluster. " +
			"Keep it for as long as the volumes with the sessions."}
		err = c.Create(ctx, record)
	}
	if err != nil {
		return record, err
	}
	next := record.DeepCopy()
	if next.Data == nil {
		next.Data = map[string]string{}
	}
	if next.Data[modeKey], err = currentMode(ctx, reader, cluster, record); err != nil {
		return record, err
	}
	if record.Data[fromStartKey] == "" {
		next.Data[fromStartKey] = notStarted
		if record.Data[tenantListKey] == "" && wantsOnlyListed(cluster, next) && !takesVolumesOver(cluster) {
			there, err := hasNodesOrVolumes(ctx, reader, cluster)
			if err != nil {
				return record, err
			}
			if !there {
				next.Data[fromStartKey] = fromStart(record, cluster)
			}
		}
	}
	if maps.Equal(next.Data, record.Data) {
		return record, nil
	}
	return next, c.Update(ctx, next) // fails if it was changed since it was read
}

func takesVolumesOver(cluster *kvcachev1alpha1.KVCacheCluster) bool {
	return cluster.Spec.AgentState != nil && cluster.Spec.AgentState.Takeover != nil
}

func hasNodesOrVolumes(ctx context.Context, reader client.Reader, cluster *kvcachev1alpha1.KVCacheCluster) (bool, error) {
	err := reader.Get(ctx, types.NamespacedName{Namespace: cluster.Namespace, Name: childName(cluster.Name, "nodes")}, &appsv1.StatefulSet{})
	if !apierrors.IsNotFound(err) { // also those of another cluster
		return true, err
	}
	var claims corev1.PersistentVolumeClaimList
	if err := reader.List(ctx, &claims, client.InNamespace(cluster.Namespace)); err != nil {
		return true, err
	}
	for _, c := range claims.Items {
		if strings.Contains(c.Name, "-"+childName(cluster.Name, "nodes")+"-") {
			return true, nil
		}
	}
	return false, nil
}

// changeRecord keeps all other keys.
func changeRecord(ctx context.Context, c client.Client, record *corev1.ConfigMap, values map[string]string) (*corev1.ConfigMap, error) {
	record = record.DeepCopy()
	if record.Data == nil {
		record.Data = map[string]string{}
	}
	maps.Copy(record.Data, values)
	return record, c.Update(ctx, record) // fails if it was changed since it was read
}

func notFromStart(ctx context.Context, c client.Client, record *corev1.ConfigMap) (*corev1.ConfigMap, error) {
	if record.Data[fromStartKey] == notStarted {
		return record, nil
	}
	return changeRecord(ctx, c, record, map[string]string{fromStartKey: notStarted})
}

// unapproved returns the tenants that have a name because it was free.
func (l tenantList) unapproved() (names []string) {
	for _, t := range l.Tenants {
		if t.Unapproved {
			names = append(names, t.Name)
		}
	}
	return names
}

// parseListVersion returns what comparedAnnotation says. What it cannot read fits no list.
func parseListVersion(s string) *kvcachev1alpha1.TenantListVersion {
	record, version, _ := strings.Cut(s, "/")
	n, err := strconv.ParseInt(version, 10, 64)
	if err != nil {
		return nil
	}
	return &kvcachev1alpha1.TenantListVersion{RecordID: record, ListVersion: n}
}

// notCompared returns the record with the list that counts now, the version of that, and why
// the volumes of another cluster must wait, or "". A tenant reads what is stored on them under the name of
// its data, and that can be from somebody else. So whoever takes them over says for each one
// with which version of the list they have compared the names. `compared` has that by the
// name of the claim.
func (r *KVCacheClusterReconciler) notCompared(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet,
	record *corev1.ConfigMap, compared map[string]*kvcachev1alpha1.TenantListVersion) (_ *corev1.ConfigMap, now kvcachev1alpha1.TenantListVersion, why string, err error) {
	record, err = notFromStart(ctx, r.Client, record) // from here on nobody gets a name without an approval
	if err != nil {
		return record, now, "", err
	}
	now.RecordID = string(record.UID)
	body := record.Data[tenantListKey]
	if body == "" {
		if wantsOnlyListed(cluster, record) || isOnlyListed(live) {
			return record, now, fmt.Sprintf("the ConfigMap %s does not have the list of tenants yet", record.Name), nil
		}
		return record, now, "", nil
	}
	list, err := parseTenantList(body)
	if err != nil {
		return record, now, fmt.Sprintf("the list of tenants in the ConfigMap %s cannot be read: %v", record.Name, err), nil
	}
	now.ListVersion = list.Version
	if len(list.Tenants) == 0 {
		return record, now, "", nil
	}
	var not []string
	for claim, with := range compared {
		if with == nil || *with != now {
			not = append(not, claim)
		}
	}
	if len(not) == 0 {
		return record, now, "", nil
	}
	slices.Sort(not)
	return record, now, fmt.Sprintf("a tenant of this cluster gets what is on %s under the name of its data. Compare the names there with "+
		"the list in the ConfigMap %s. If they are of the same tenants, add this to each of these volumes in "+
		"spec.agentState.takeover: comparedWith: {recordID: %s, listVersion: %d}",
		strings.Join(shorten(not), ", "), record.Name, now.RecordID, now.ListVersion), nil
}
