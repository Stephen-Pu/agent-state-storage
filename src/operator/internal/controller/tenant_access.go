package controller

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// With tenantAccess.mode OnlyListed the nodes let in only whom the list of tenants
// names. A process has one rule for all its life, --only-listed-tenants, so the change
// is a rolling restart. Nothing that a process has let in outlives it: a session is on
// the volume of one node, cached KV is in the memory of the process, and a node with
// the new rule takes nothing from one with the old rule.

const (
	onlyListedFlag = "--only-listed-tenants"
	// On the StatefulSet itself: `kubectl rollout undo` brings back earlier flags, not this.
	onlyListedAnnotation = "kvcache.io/only-listed-tenants"

	conditionOnlyListed  = "OnlyListedTenants"
	conditionListCurrent = "TenantListCurrent"
	// The nodes would change, but something is missing. That stays so if they are
	// deleted: their clients are still there.
	reasonNotReady = "NotReady"
	// The operator leaves the nodes as they are.
	reasonHeld = "Held"

	listMaxAgeEnv = "KVCACHE_TENANT_LIST_MAX_AGE_SECONDS"
	// Longer than the time without an operator after its machine is lost: by default,
	// Kubernetes only starts another one after about 6 minutes.
	defaultListMaxAge int32 = 900
)

// wantsOnlyListed goes by the record (ensureTenantRecord) where the spec has no mode.
func wantsOnlyListed(cluster *kvcachev1alpha1.KVCacheCluster, record *corev1.ConfigMap) bool {
	if a := cluster.Spec.TenantAccess; a != nil {
		return a.Mode == kvcachev1alpha1.OnlyListed
	}
	return record.Data[modeKey] != modeOf(cluster, kvcachev1alpha1.AnyCertificate)
}

func isOnlyListed(sts *appsv1.StatefulSet) bool {
	return sts != nil && slices.Contains(sts.Spec.Template.Spec.Containers[0].Args, onlyListedFlag)
}

func setOnlyListed(sts *appsv1.StatefulSet) {
	c := &sts.Spec.Template.Spec.Containers[0]
	c.Args = append(c.Args, onlyListedFlag)
	if !slices.ContainsFunc(c.Env, func(e corev1.EnvVar) bool { return e.Name == listMaxAgeEnv }) {
		c.Env = append(c.Env, corev1.EnvVar{Name: listMaxAgeEnv, Value: strconv.Itoa(int(defaultListMaxAge))})
	}
	// A node that has just started has no list yet and lets nobody in. If it counted as
	// ready, Kubernetes would restart the next one already, and without an operator all.
	c.ReadinessProbe.ProbeHandler = corev1.ProbeHandler{
		HTTPGet: &corev1.HTTPGetAction{Path: "/readyz", Port: intstr.FromString(metricsPortName)},
	}
	metav1.SetMetaDataAnnotation(&sts.ObjectMeta, onlyListedAnnotation, "true")
}

// listMaxAge is how long a list counts, in seconds, or nil if for good.
func listMaxAge(cluster *kvcachev1alpha1.KVCacheCluster, onlyListed bool) *int32 {
	if v := cluster.Spec.TenantListMaxAgeSeconds; v != nil || !onlyListed {
		return v
	}
	v := defaultListMaxAge
	return &v
}

// nodesOfCluster is nil if there are none. Those of another cluster of this name, which
// Kubernetes has not removed yet, say nothing about this one.
func nodesOfCluster(ctx context.Context, from client.Reader, cluster *kvcachev1alpha1.KVCacheCluster) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{}
	err := from.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: childName(cluster.Name, "nodes")}, sts)
	if err != nil {
		return nil, client.IgnoreNotFound(err)
	}
	if !metav1.IsControlledBy(sts, cluster) {
		return nil, nil
	}
	return sts, nil
}

type tenantAccessPlan struct {
	onlyListed bool
	missing    []string
	hold       bool // leave the nodes as they are: with the new settings they would not start, or must not
}

// planTenantAccess is for the nodes that are live, nil if there are none. `unapproved` are
// the tenants that got their data without an approval, where that does not count any more.
func planTenantAccess(cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet,
	tenants []kvcachev1alpha1.KVCacheTenant, unapproved []string) tenantAccessPlan {
	var missing []string // without which such a node does not start
	if b := cluster.Spec.NixlBackend; b != "" && b != "loopback" {
		missing = append(missing, fmt.Sprintf("spec.nixlBackend: loopback (%s does not ask who connects)", b))
	}
	// It stays so, whatever else changes. Without a mode in the spec, the record says that it was so.
	if isOnlyListed(live) || live != nil && (live.Annotations[onlyListedAnnotation] != "" || cluster.Spec.TenantAccess == nil) {
		return tenantAccessPlan{true, missing, len(missing) > 0}
	}
	// Whoever can write to etcd can write the list. A new cluster has no such condition yet.
	etcd := meta.FindStatusCondition(cluster.Status.Conditions, conditionEtcdAccess)
	disabled := cluster.Spec.Etcd != nil && cluster.Spec.Etcd.AccessControl == accessControlDisabled
	if !cluster.Spec.ByoEtcd && (disabled || etcd != nil && etcd.Status == metav1.ConditionFalse ||
		live != nil && (etcd == nil || etcd.Status != metav1.ConditionTrue)) {
		missing = append(missing, conditionEtcdAccess)
	}
	for _, name := range unapproved { // others may have stored something under these names since
		missing = append(missing, ofTenant(dataBoundConditionType, name))
	}
	was := meta.FindStatusCondition(cluster.Status.Conditions, conditionOnlyListed)
	if live == nil && (was == nil || was.Reason != reasonNotReady) { // new: it has no clients yet
		return tenantAccessPlan{true, missing, len(missing) > 0}
	}
	for _, t := range tenants {
		if t.Spec.ClusterRef != cluster.Name || !t.DeletionTimestamp.IsZero() {
			continue
		}
		for _, typ := range []string{dataBoundConditionType, identitiesPublishedConditionType} {
			if m := ofTenant(typ, t.Name); !isTrueNow(t.Status.Conditions, typ, t.Generation) && !slices.Contains(missing, m) {
				missing = append(missing, m)
			}
		}
	}
	if a := cluster.Spec.TenantAccess; a == nil || a.WithoutExpectedCalls == "" {
		for _, typ := range []string{expectedCallsConditionType, callsComparedConditionType} {
			if !isTrueNow(cluster.Status.Conditions, typ, cluster.Generation) {
				missing = append(missing, typ)
			}
		}
	}
	return tenantAccessPlan{onlyListed: len(missing) == 0, missing: missing}
}

func ofTenant(condition, name string) string {
	return fmt.Sprintf("%s of KVCacheTenant %s", condition, name)
}

func isTrueNow(conditions []metav1.Condition, typ string, generation int64) bool {
	c := meta.FindStatusCondition(conditions, typ)
	return c != nil && c.Status == metav1.ConditionTrue && c.ObservedGeneration == generation
}

func (r *KVCacheClusterReconciler) planTenantAccess(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	live *appsv1.StatefulSet, record *corev1.ConfigMap) (tenantAccessPlan, error) {
	if !wantsOnlyListed(cluster, record) {
		return tenantAccessPlan{}, nil
	}
	var tenants kvcachev1alpha1.KVCacheTenantList
	if err := r.List(ctx, &tenants, client.InNamespace(cluster.Namespace)); err != nil {
		return tenantAccessPlan{}, err
	}
	var unapproved []string
	if body := record.Data[tenantListKey]; body != "" && !isFromStart(record, cluster) {
		list, err := parseTenantList(body)
		if err != nil {
			return tenantAccessPlan{}, fmt.Errorf("ConfigMap %s: %w", record.Name, err)
		}
		unapproved = list.unapproved()
	}
	return planTenantAccess(cluster, live, tenants.Items, unapproved), nil
}

// ---- from one tenant to another --------------------------------------------

// nodeLists says by which list each node goes, where only the list counts. What one
// tenant had, another one gets when no node can mix up the two:
//
//   - An identity, when every node goes by the version where nobody had it, or by a later
//     one. Otherwise the new owner would get the data of the old one from some node.
//   - Data, when every node was started since. What was let in by an earlier list can
//     still write for as long as the process lives. A node does not take it from another
//     one either (IdentityGate::Takes).
//
// It uses no clock, so it does not matter how long a list counts. Kubernetes starts a
// node of a StatefulSet only when the one before has ended, unless somebody deletes a Pod
// by force. The README says so.
type nodeLists struct {
	inEtcd     int64 // the version that etcd had before the rest was read
	onlyListed bool  // the nodes go by the list, or are on the way to that; otherwise they will soon
	settled    bool  // Kubernetes runs these nodes, and no others
	nodes      []askingProcess
	restart    string // how to do that
}

func (r *TenantListReconciler) nodeLists(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	record *corev1.ConfigMap, asked askingNodes, inEtcd int64) (*nodeLists, error) {
	live, err := nodesOfCluster(ctx, r.reader(), cluster)
	if err != nil || !isOnlyListed(live) && !wantsOnlyListed(cluster, record) {
		return nil, err
	}
	n := &nodeLists{
		inEtcd:     inEtcd,
		onlyListed: live == nil || isOnlyListed(live), // none yet, or somebody replaces them
		settled:    live != nil && allUpdated(live, cluster.Spec.NodeReplicas),
		restart:    fmt.Sprintf("kubectl rollout restart statefulset/%s --namespace %s", childName(cluster.Name, "nodes"), cluster.Namespace),
	}
	newest := newestAsking(asked)
	for _, name := range nodeNames(cluster) {
		p := newest[name]
		p.Node = name
		n.nodes = append(n.nodes, p)
	}
	return n, nil
}

// notAt returns what is missing until every node goes by this version, or "".
func (n *nodeLists) notAt(version int64) string {
	return n.missing(version, fmt.Sprintf("all nodes go by version %d of the list", version),
		func(p askingProcess) int64 { return p.List })
}

// notRestarted returns what is missing until every node was started with this version.
func (n *nodeLists) notRestarted(version int64) string {
	if n == nil {
		return ""
	}
	return n.missing(version, fmt.Sprintf("all nodes were restarted since version %d of the list (%s)", version, n.restart),
		func(p askingProcess) int64 { return p.First })
}

func (n *nodeLists) missing(version int64, what string, of func(askingProcess) int64) string {
	if n == nil {
		return ""
	}
	if !n.onlyListed {
		if version > n.inEtcd { // a node that starts now could still find the one before
			return "etcd has the version where nobody has it, which takes a moment"
		}
		return ""
	}
	var not []string
	for _, p := range n.nodes {
		if !p.OnlyListed || of(p) < version {
			not = append(not, p.Node)
		}
	}
	switch {
	case len(not) > 0:
		return what + "; not yet: " + strings.Join(shorten(not), ", ")
	case !n.settled:
		return what + "; Kubernetes is still changing them"
	}
	return ""
}

// allUpdated is false while there is a Pod of before the last change.
func allUpdated(sts *appsv1.StatefulSet, replicas int32) bool {
	return sts.Status.ObservedGeneration >= sts.Generation && sts.Status.UpdatedReplicas == replicas && sts.Status.Replicas == replicas
}

// ---- what the nodes do -----------------------------------------------------

// reportAccess writes whether all nodes let in only whom the list names, and whether
// they have a list that counts. The two differ: a node with the new rule whose list is
// too old lets nobody in.
func (r *TenantListReconciler) reportAccess(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	record *corev1.ConfigMap, tenants []kvcachev1alpha1.KVCacheTenant, unapproved []string, asked askingNodes, listErr error) error {
	before := cluster.Status.DeepCopy()
	live, err := nodesOfCluster(ctx, r.Client, cluster)
	if err != nil {
		return err
	}
	if wantsOnlyListed(cluster, record) {
		plan := planTenantAccess(cluster, live, tenants, unapproved)
		meta.SetStatusCondition(&cluster.Status.Conditions, onlyListedCondition(cluster, live, plan, asked, listErr))
	} else {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, conditionOnlyListed)
	}
	if limit := listMaxAge(cluster, isOnlyListed(live)); limit != nil {
		meta.SetStatusCondition(&cluster.Status.Conditions, listCurrentCondition(cluster, *limit, asked, listErr))
	} else {
		meta.RemoveStatusCondition(&cluster.Status.Conditions, conditionListCurrent)
	}
	if equality.Semantic.DeepEqual(*before, cluster.Status) {
		return nil
	}
	return client.IgnoreNotFound(r.Status().Update(ctx, cluster))
}

func onlyListedCondition(cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet, plan tenantAccessPlan,
	asked askingNodes, listErr error) metav1.Condition {
	c := metav1.Condition{Type: conditionOnlyListed, ObservedGeneration: cluster.Generation, Status: metav1.ConditionFalse}
	switch {
	case plan.hold:
		c.Reason, c.Message = reasonHeld, "the nodes are not started without "+strings.Join(shorten(plan.missing), ", ")
		if live != nil {
			c.Message = "the nodes keep their old settings, because they would not start without " + strings.Join(shorten(plan.missing), ", ")
		} else if cluster.Spec.TenantAccess == nil {
			c.Message += ". The nodes of a new cluster let in only whom the list of tenants names. " +
				"To let in everybody who has a certificate, set spec.tenantAccess.mode: " + kvcachev1alpha1.AnyCertificate
		}
		return c
	case len(plan.missing) > 0:
		c.Reason, c.Message = reasonNotReady, "missing: "+strings.Join(shorten(plan.missing), ", ")
		return c
	case listErr != nil:
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, "NotKnown", fmt.Sprintf("%.1000s", listErr.Error())
		return c
	}
	var not []string
	newest := newestAsking(asked)
	for _, node := range nodeNames(cluster) {
		if !newest[node].OnlyListed {
			not = append(not, node)
		}
	}
	replicas := cluster.Spec.NodeReplicas
	// A process that has never reached etcd cannot say what it does. Kubernetes knows it.
	restarted := isOnlyListed(live) && allUpdated(live, replicas)
	if len(not) > 0 || !restarted {
		c.Reason = "Switching"
		owned := meta.FindStatusCondition(cluster.Status.Conditions, conditionVolumesOwned)
		if owned != nil && owned.Status != metav1.ConditionTrue {
			c.Reason = reasonHeld
			c.Message = "no node is started, added or updated while " + conditionVolumesOwned + " is not True. "
		}
		c.Message += fmt.Sprintf("%d of %d nodes say that they let in only whom the list names", int(replicas)-len(not), replicas)
		if len(not) > 0 {
			c.Message += "; not yet: " + strings.Join(shorten(not), ", ")
		} else {
			c.Message += "; Kubernetes has not restarted all of them yet"
		}
		return c
	}
	c.Status, c.Reason, c.Message = metav1.ConditionTrue, "AllNodes", fmt.Sprintf("%d nodes", replicas)
	if cluster.Spec.ByoEtcd {
		c.Message += ". Whoever can write to your etcd can change the list"
	}
	return c
}

func listCurrentCondition(cluster *kvcachev1alpha1.KVCacheCluster, limit int32, asked askingNodes, listErr error) metav1.Condition {
	c := metav1.Condition{Type: conditionListCurrent, ObservedGeneration: cluster.Generation, Status: metav1.ConditionFalse}
	if listErr != nil {
		c.Status, c.Reason, c.Message = metav1.ConditionUnknown, "NotKnown", fmt.Sprintf("%.1000s", listErr.Error())
		return c
	}
	newest := newestAsking(asked)
	var not []string
	for _, node := range nodeNames(cluster) {
		switch p, there := newest[node]; {
		case !asked.Registered[node]:
			not = append(not, node+" is not registered in etcd")
		case !there:
			not = append(not, node+" has not asked")
		case p.List == 0:
			not = append(not, node+" has no list that it knows to be the current one")
		case p.MaxAge == 0:
			not = append(not, node+" does not say how long its list counts: its image is older than the operator")
		case p.MaxAge != int64(limit): // a node has the new one when it has restarted
			not = append(not, fmt.Sprintf("%s still goes by %d seconds, not %d", node, p.MaxAge, limit))
		}
	}
	if len(not) > 0 {
		c.Reason, c.Message = "NotConfirmed", strings.Join(shorten(not), "; ")
		return c
	}
	c.Status, c.Reason = metav1.ConditionTrue, "Confirmed"
	c.Message = fmt.Sprintf("%d nodes have a list that was the current one within the last %d seconds",
		cluster.Spec.NodeReplicas, limit)
	return c
}

func shorten(all []string) []string {
	if n := len(all) - maxCallsInMessage; n > 0 {
		return append(all[:maxCallsInMessage:maxCallsInMessage], fmt.Sprintf("and %d more", n))
	}
	return all
}

func nodeNames(cluster *kvcachev1alpha1.KVCacheCluster) (names []string) {
	for i := range cluster.Spec.NodeReplicas {
		names = append(names, fmt.Sprintf("%s-%d", childName(cluster.Name, "nodes"), i))
	}
	return names
}

// newestAsking has the last process of each node. An earlier one of the same name can
// still be in etcd for a while.
func newestAsking(asked askingNodes) map[string]askingProcess {
	newest := map[string]askingProcess{}
	for _, p := range asked.Processes {
		if p.created > newest[p.Node].created {
			newest[p.Node] = p
		}
	}
	return newest
}
