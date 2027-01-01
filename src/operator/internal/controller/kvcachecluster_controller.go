// LLD §8.2 — KVCacheCluster controller.
//
// Reconcile drives a four-resource desired-state tree per cluster CR:
//
//   1. ServiceAccount  (the SA every kvstore-node pod runs under)
//   2. ConfigMap       (cluster identity, NIXL backend, tier sizes,
//                       etcd endpoints — rendered as YAML)
//   3. Headless Service (per-pod DNS for the StatefulSet pods)
//   4. StatefulSet     (kvstore-node replicas; per-pod PVCs for agent
//                       session state, and for NVMe when configured)
//
// Each resource is built by a pure function in resources.go and applied
// via the "ensure" loop below: GET → if absent CREATE, else PATCH the
// spec subset we own. Drift on fields we don't touch (e.g. operator
// labels added by other controllers) is preserved.
//
// Status (.status.nodesActive etc.) is currently derived from the
// StatefulSet's ReadyReplicas; the etcd-backed counts will land once
// the membership FSM exposes a richer health signal (Phase H-2).
package controller

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
	"sigs.k8s.io/controller-runtime/pkg/log"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// KVCacheClusterReconciler reconciles a KVCacheCluster object.
type KVCacheClusterReconciler struct {
	client.Client
	Scheme *runtime.Scheme

	// Members reports per-cluster membership counts from etcd. The
	// production binding (`EtcdMemberCounter`) dials the in-cluster
	// etcd Service; unit tests swap a fake. Nil falls back to the
	// StatefulSet-only status path.
	Members MemberCounter

	// EtcdAccess sets up the users of an etcd with access control. Nil never
	// does; unit tests have no etcd.
	EtcdAccess EtcdAccess

	// APIReader checks claims, pods and takeover requests past the cache.
	// Nil falls back to Client.
	APIReader client.Reader
}

// +kubebuilder:rbac:groups=kvcache.io,resources=kvcacheclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=kvcache.io,resources=kvcacheclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=apps,resources=statefulsets;daemonsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=services;configmaps;secrets;serviceaccounts,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups="",resources=persistentvolumeclaims,verbs=list;update
// +kubebuilder:rbac:groups="",resources=pods,verbs=list
// +kubebuilder:rbac:groups="",resources=events,verbs=create;patch

func (r *KVCacheClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	logger := log.FromContext(ctx)
	var cluster kvcachev1alpha1.KVCacheCluster
	if err := r.Get(ctx, req.NamespacedName, &cluster); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !cluster.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	// 1. ServiceAccount
	sa := DesiredServiceAccount(&cluster)
	if err := r.ensureOwned(ctx, &cluster, sa, mergeServiceAccount); err != nil {
		return ctrl.Result{}, err
	}

	// 1b. mTLS Secret (self-signed, leaf rotates ~90 days; CA stable).
	// PlanMtlsSecret inspects the live Secret and either creates,
	// no-ops, or rotates just the leaf. We capture the resulting
	// NotAfter to surface on .status.
	leafNotAfter, err := r.ensureMtlsSecret(ctx, &cluster)
	if err != nil {
		return r.waitIfNotOwned(ctx, &cluster, err)
	}

	// 1c. The kind of etcd, which the nodes and the control plane have to
	// know, and the Secret with its certificates and passwords.
	liveEtcd, err := r.liveStatefulSet(ctx, &cluster, "etcd")
	if err != nil {
		return ctrl.Result{}, err
	}
	etcd := planEtcd(&cluster, liveEtcd)
	var etcdSecret *corev1.Secret
	if etcd.secured {
		if etcdSecret, err = r.ensureEtcdAccessSecret(ctx, &cluster); err != nil {
			return r.waitIfNotOwned(ctx, &cluster, err)
		}
	}

	// 2. ConfigMap
	cm := DesiredConfigMap(&cluster, etcd.secured)
	if err := r.ensureOwned(ctx, &cluster, cm, mergeConfigMap); err != nil {
		return ctrl.Result{}, err
	}

	// 3. Headless Service
	svc := DesiredHeadlessService(&cluster)
	if unlabelled, err := r.hasUnlabelledNodes(ctx, &cluster); err != nil {
		return ctrl.Result{}, err
	} else if unlabelled {
		svc.Spec.Selector = labelsFor(&cluster)
	}
	if err := r.ensureOwned(ctx, &cluster, svc, mergeService); err != nil {
		return ctrl.Result{}, err
	}

	// 4. StatefulSet (kvstore-node)
	live, err := r.liveStatefulSet(ctx, &cluster, "nodes")
	if err != nil {
		return ctrl.Result{}, err
	}
	nodes, others := live, live != nil && !metav1.IsControlledBy(live, &cluster)
	if others {
		nodes = nil
	}
	tenants, err := ensureTenantRecord(ctx, r.Client, r.reader(), &cluster)
	if err != nil {
		return ctrl.Result{}, err
	}
	access, err := r.planTenantAccess(ctx, &cluster, nodes, tenants)
	if err != nil {
		return ctrl.Result{}, err
	}
	if !access.onlyListed || nodes != nil && !isOnlyListed(nodes) {
		if tenants, err = notFromStart(ctx, r.Client, tenants); err != nil {
			return ctrl.Result{}, err
		}
	}
	if tenants, err = writeMode(ctx, r.Client, tenants, &cluster, access.onlyListed); err != nil {
		return ctrl.Result{}, err
	}
	agentState := []metav1.Condition{planAgentState(&cluster, live)}
	onVolume := agentState[0].Status == metav1.ConditionTrue
	held := false
	if onVolume {
		owned, err := r.ownAgentStateVolumes(ctx, &cluster, live, tenants)
		if err == errTakeoverChanged {
			// Replan with the new cluster before touching the StatefulSet.
			return ctrl.Result{Requeue: true}, nil
		}
		if err != nil {
			return ctrl.Result{}, err
		}
		held = owned.Status != metav1.ConditionTrue
		agentState = append(agentState, owned)
	}
	sts := DesiredStatefulSet(&cluster, onVolume, etcd.secured)
	if access.onlyListed {
		setOnlyListed(sts)
	}
	if held || access.hold || others {
		err = r.shrinkNodes(ctx, &cluster, nodes)
	} else {
		err = r.ensureOwned(ctx, &cluster, sts, mergeStatefulSet)
	}
	if err != nil {
		return ctrl.Result{}, err
	}

	// 5. In-cluster etcd peer group, unless the user opted into BYO.
	etcdAccess, err := r.ensureEtcd(ctx, &cluster, liveEtcd, etcd, etcdSecret)
	if err != nil {
		return ctrl.Result{}, err
	}

	// 6. Control-plane StatefulSet + headless Service.
	liveCp := &appsv1.StatefulSet{}
	if err := r.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: childName(cluster.Name, "cp")}, liveCp); client.IgnoreNotFound(err) != nil {
		return ctrl.Result{}, err
	}
	notOurs := liveCp.Name != "" && !metav1.IsControlledBy(liveCp, &cluster)
	if image := controlPlaneImage(&cluster, liveCp); image != "" && !notOurs {
		if err := r.ensureOwned(ctx, &cluster, DesiredControlPlaneService(&cluster), mergeService); err != nil {
			return ctrl.Result{}, err
		}
		if err := r.ensureOwned(ctx, &cluster, DesiredControlPlaneStatefulSet(&cluster, image, etcd.secured), mergeStatefulSet); err != nil {
			return ctrl.Result{}, err
		}
	}
	conditions := append(agentState, controlPlaneCondition(&cluster, liveCp), etcdAccess)

	// 7. Status — StatefulSet ReadyReplicas + etcd-backed counts when
	//    available + the mTLS leaf NotAfter from step 1b.
	if err := r.updateStatus(ctx, &cluster, sts, leafNotAfter, conditions); err != nil {
		logger.Error(err, "status update failed (non-fatal)")
	}

	// Schedule the next reconcile so the cert rotation reconciler runs
	// even when nothing else on the cluster changes. The interval is
	// far below the leaf validity so we wake up many times before the
	// rotation window opens.
	if etcd.replace || etcdAccess.Status == metav1.ConditionUnknown {
		return ctrl.Result{RequeueAfter: etcdRetryInterval}, nil
	}
	if held || others || notOurs || etcdAccess.Reason == "NotOwned" || len(access.missing) > 0 {
		return ctrl.Result{RequeueAfter: heldRequeueInterval}, nil
	}
	return ctrl.Result{RequeueAfter: mtlsRotationCheckInterval}, nil
}

// liveStatefulSet returns nil if there is none.
func (r *KVCacheClusterReconciler) liveStatefulSet(ctx context.Context,
	cluster *kvcachev1alpha1.KVCacheCluster, child string) (*appsv1.StatefulSet, error) {
	sts := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{Namespace: cluster.Namespace, Name: childName(cluster.Name, child)}, sts)
	if apierrors.IsNotFound(err) {
		return nil, nil
	}
	return sts, err
}

// hasUnlabelledNodes reports whether node pods made by an earlier operator still
// run. They have no component label, and pods lose their DNS names when the
// Service stops selecting them.
func (r *KVCacheClusterReconciler) hasUnlabelledNodes(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) (bool, error) {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(cluster.Namespace),
		client.MatchingLabels(labelsFor(cluster))); err != nil {
		return false, err
	}
	for _, p := range pods.Items {
		if p.Labels[componentLabel] == "" {
			return true, nil
		}
	}
	return false, nil
}

// controlPlaneImage returns the image to run, or "" for no control plane. An
// existing one keeps its image when the spec names none, so that it still gets
// every other change. `live` has no containers when there is none.
func controlPlaneImage(cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet) string {
	if cp := cluster.Spec.ControlPlane; cp != nil && cp.Image != "" {
		return cp.Image
	}
	for _, c := range live.Spec.Template.Spec.Containers {
		if c.Name == cpContainerName {
			return c.Image
		}
	}
	return ""
}

// controlPlaneCondition describes the control plane. The Ready condition is
// only about the nodes.
func controlPlaneCondition(cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet) metav1.Condition {
	c := metav1.Condition{Type: conditionControlPlane, Status: metav1.ConditionFalse}
	if live.Name != "" && !metav1.IsControlledBy(live, cluster) {
		c.Reason = "NotOwned"
		c.Message = notOwned{kind: "StatefulSet", Object: live}.Error()
		return c
	}
	image := controlPlaneImage(cluster, live)
	if image == "" {
		c.Reason = "ImageNotSpecified"
		c.Message = "There is no control plane. Set spec.controlPlane.image; the node image does not contain one."
		return c
	}
	want := *DesiredControlPlaneStatefulSet(cluster, image, false).Spec.Replicas
	c.Reason = "BelowReplicaTarget"
	if live.Status.ReadyReplicas == want {
		c.Status, c.Reason = metav1.ConditionTrue, "AllReplicasReady"
	}
	if cp := cluster.Spec.ControlPlane; cp == nil || cp.Image == "" {
		c.Message = "spec.controlPlane.image is not set. The control plane keeps the image " + image + "."
	}
	return c
}

// notOwned is an object with the name of one of this cluster. A deleted cluster leaves some
// for a while.
type notOwned struct {
	kind string
	client.Object
	inMemory []string // of a StatefulSet: its pods that have no volume for sessions
}

func (o notOwned) Error() string {
	owner := "It has no owner"
	if c := metav1.GetControllerOf(o); c != nil {
		owner = fmt.Sprintf("Its owner is %s %s with the UID %s", c.Kind, c.Name, c.UID)
	}
	loses := losesSessions(o.inMemory)
	if loses == "" && o.hasSessionsInMemory() {
		loses = "It has no volume for sessions, so those that it holds are lost with it. "
	}
	return fmt.Sprintf("%s %s does not belong to this cluster, so it is left as it is. %s. "+
		"Kubernetes removes it if its cluster was deleted. %sIf it stays and nothing else needs it, %s",
		o.kind, o.GetName(), owner, loses, deleteAsSeen(o.kind, o))
}

func losesSessions(pods []string) string {
	if len(pods) == 0 {
		return ""
	}
	if n := len(pods) - maxVolumesInMessage; n > 0 {
		pods = append(slices.Clone(pods[:maxVolumesInMessage]), fmt.Sprintf("and %d more", n))
	}
	return "These pods have no volume for sessions, so those that they hold are lost with them: " +
		strings.Join(pods, ", ") + ". "
}

// deleteAsSeen ends a sentence with a command that deletes the object as it is now. Somebody may
// run it later, when another object has the name, or the same one another owner. Kubernetes
// refuses it then.
func deleteAsSeen(kind string, o client.Object) string {
	api := "/api/v1"
	if kind == "StatefulSet" {
		api = "/apis/apps/v1"
	}
	return fmt.Sprintf("run the command at the end. It deletes only the object with the UID %s, and only while "+
		"nothing about it has changed. It does not stop clients or save data, so do that first. If it is "+
		"refused, read this message again instead of putting in a newer version. Command: echo '{\"propagationPolicy\":"+
		"\"Background\",\"preconditions\":{\"uid\":\"%s\",\"resourceVersion\":\"%s\"}}' | kubectl delete --raw "+
		"%s/namespaces/%s/%ss/%s -f -", o.GetUID(), o.GetUID(), o.GetResourceVersion(), api, o.GetNamespace(),
		strings.ToLower(kind), o.GetName())
}

func (o notOwned) hasSessionsInMemory() bool {
	component, onVolume := "", false
	switch x := o.Object.(type) {
	case *appsv1.StatefulSet:
		component, onVolume = x.Spec.Template.Labels[componentLabel], hasClaimTemplate(x, agentStateVolume)
	case *corev1.Pod:
		component = x.Labels[componentLabel]
		onVolume = slices.ContainsFunc(x.Spec.Volumes, func(v corev1.Volume) bool {
			return v.Name == agentStateVolume && v.PersistentVolumeClaim != nil
		})
	default:
		return false
	}
	// The nodes of an earlier operator have no component.
	return !onVolume && component != "etcd" && component != "control-plane"
}

// leftover returns a notOwned error if something that a deleted cluster of the same name has
// left still mounts a Secret of this one. A pod mounts it by name, so it would get the new
// Secret as soon as there is one. Pods that the operator did not make do not count: they may
// wait for the Secret.
func (r *KVCacheClusterReconciler) leftover(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) error {
	mounts := func(pod *corev1.PodSpec) bool {
		return slices.ContainsFunc(pod.Volumes, func(v corev1.Volume) bool {
			return v.Secret != nil && (v.Secret.SecretName == MtlsSecretName(cluster.Name) ||
				v.Secret.SecretName == EtcdAccessSecretName(cluster.Name))
		})
	}
	of := []client.ListOption{client.InNamespace(cluster.Namespace), client.MatchingLabels{"kvcache.io/cluster": cluster.Name}}
	var sets appsv1.StatefulSetList
	if err := r.reader().List(ctx, &sets, of...); err != nil {
		return err
	}
	ours := map[types.UID]bool{}
	var left *appsv1.StatefulSet
	for i := range sets.Items {
		s := &sets.Items[i]
		if metav1.IsControlledBy(s, cluster) {
			ours[s.UID] = true
		} else if left == nil && mounts(&s.Spec.Template.Spec) {
			left = s
		}
	}
	if left != nil {
		return r.notOwnedSet(ctx, cluster, left)
	}
	// After the StatefulSets: one of them could make another pod in between.
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, of...); err != nil {
		return err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed || !mounts(&p.Spec) {
			continue
		}
		// A StatefulSet takes over a pod of nobody. One that is older than this cluster was not
		// made for it. One that is younger can still be from another cluster.
		if o := metav1.GetControllerOf(p); o == nil || !ours[o.UID] || p.CreationTimestamp.Before(&cluster.CreationTimestamp) {
			return notOwned{kind: "Pod", Object: p}
		}
	}
	return nil
}

// notOwnedSet is the notOwned error for a StatefulSet. What its template says of the volume for
// sessions is not true of a pod that it has taken over, so this looks at the pods.
func (r *KVCacheClusterReconciler) notOwnedSet(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	s *appsv1.StatefulSet) error {
	pods, err := r.podsInMemory(ctx, cluster, s)
	if err != nil {
		return err
	}
	return notOwned{kind: "StatefulSet", Object: s, inMemory: pods}
}

// podsInMemory names the running nodes that have no volume for sessions and that go with the
// StatefulSet.
func (r *KVCacheClusterReconciler) podsInMemory(ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster,
	s *appsv1.StatefulSet) ([]string, error) {
	var pods corev1.PodList
	if err := r.reader().List(ctx, &pods, client.InNamespace(s.Namespace),
		client.MatchingLabels{"kvcache.io/cluster": cluster.Name}); err != nil {
		return nil, err
	}
	selector, err := metav1.LabelSelectorAsSelector(s.Spec.Selector)
	if err != nil {
		return nil, err
	}
	var names []string
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase == corev1.PodSucceeded || p.Status.Phase == corev1.PodFailed {
			continue
		}
		goes := metav1.IsControlledBy(p, s)
		if metav1.GetControllerOf(p) == nil { // it takes over its own pods of nobody
			ordinal, ok := strings.CutPrefix(p.Name, s.Name+"-")
			_, err := strconv.ParseUint(ordinal, 10, 31)
			goes = ok && err == nil && selector.Matches(labels.Set(p.Labels))
		}
		if goes && (notOwned{kind: "Pod", Object: p}).hasSessionsInMemory() {
			names = append(names, p.Name)
		}
	}
	return names, nil
}

// waitIfNotOwned is for a Secret that every pod would start with. Whoever has a certificate or
// a password of the other cluster could use this one with it, so nothing is started or changed.
func (r *KVCacheClusterReconciler) waitIfNotOwned(ctx context.Context,
	cluster *kvcachev1alpha1.KVCacheCluster, err error) (ctrl.Result, error) {
	var other notOwned
	if !errors.As(err, &other) {
		return ctrl.Result{}, err
	}
	if meta.SetStatusCondition(&cluster.Status.Conditions, metav1.Condition{Type: "Ready", Status: metav1.ConditionFalse,
		Reason: "NotOwned", Message: other.Error()}) {
		if err := r.Status().Update(ctx, cluster); err != nil {
			return ctrl.Result{}, err
		}
	}
	return ctrl.Result{RequeueAfter: heldRequeueInterval}, nil
}

// planAgentState decides whether the nodes keep agent session state on a
// volume, and returns the decision as the AgentStatePersistent condition.
// `live` is nil when there is no StatefulSet.
//
// Kubernetes does not allow a claim template to be added to a StatefulSet, and
// a pod that mounts a missing one is never created. A StatefulSet from before
// this volume existed is therefore left without it until someone recreates it.
func planAgentState(cluster *kvcachev1alpha1.KVCacheCluster, live *appsv1.StatefulSet) metav1.Condition {
	c := metav1.Condition{Type: "AgentStatePersistent", Status: metav1.ConditionFalse}
	if !wantsAgentStateVolume(cluster) {
		c.Reason = "Disabled"
		c.Message = "agentState.enabled is false: a pod restart erases agent session state"
		return c
	}
	if live != nil && !hasClaimTemplate(live, agentStateVolume) {
		c.Reason = "StatefulSetHasNoVolume"
		c.Message = fmt.Sprintf("a pod restart erases agent session state: StatefulSet %s was created "+
			"without a volume for it, and Kubernetes does not allow one to be added. To have it recreated "+
			"with the volume, which restarts all nodes at once and erases the sessions they hold now, %s",
			live.Name, deleteAsSeen("StatefulSet", live))
		return c
	}
	c.Status = metav1.ConditionTrue
	c.Reason = "OnVolume"
	c.Message = "each node keeps agent session state on its own volume"
	return c
}

// ensureMtlsSecret creates the per-cluster mTLS Secret on first
// reconcile and rotates the leaf cert (keeping the CA stable) once the
// live cert enters its rotation window. Returns the leaf's NotAfter so
// the caller can surface it on .status.
func (r *KVCacheClusterReconciler) ensureMtlsSecret(
	ctx context.Context, cluster *kvcachev1alpha1.KVCacheCluster) (time.Time, error) {
	var existing corev1.Secret
	err := r.Get(ctx,
		client.ObjectKey{Name: MtlsSecretName(cluster.Name), Namespace: cluster.Namespace},
		&existing)
	var live *corev1.Secret
	if err == nil {
		live = &existing
		if !metav1.IsControlledBy(live, cluster) {
			return time.Time{}, notOwned{kind: "Secret", Object: live}
		}
	} else if !apierrors.IsNotFound(err) {
		return time.Time{}, err
	} else if err := r.leftover(ctx, cluster); err != nil {
		return time.Time{}, err
	}

	plan, err := PlanMtlsSecret(cluster, live)
	if err != nil {
		return time.Time{}, err
	}
	switch plan.Action {
	case MtlsNoop:
		return plan.LeafNotAfter, nil

	case MtlsCreate:
		if err := controllerutil.SetControllerReference(cluster, plan.Desired, r.Scheme); err != nil {
			return time.Time{}, err
		}
		if err := r.Create(ctx, plan.Desired); err != nil {
			return time.Time{}, err
		}
		return plan.LeafNotAfter, nil

	case MtlsRotateLeaf:
		// Live Secret is preserved; only tls.crt + tls.key change.
		existing.Data[mtlsKeyTLSCert] = plan.Desired.Data[mtlsKeyTLSCert]
		existing.Data[mtlsKeyTLSKey]  = plan.Desired.Data[mtlsKeyTLSKey]
		if err := r.Update(ctx, &existing); err != nil {
			return time.Time{}, err
		}
		return plan.LeafNotAfter, nil
	}
	return plan.LeafNotAfter, nil
}

// ensureOwned is the GET / CREATE / PATCH loop shared by every dependent
// resource. The `merge` callback gets (existing, desired) and applies
// the operator-owned spec subset onto `existing`; the returned bool
// signals whether an Update should be issued.
func (r *KVCacheClusterReconciler) ensureOwned(
	ctx context.Context,
	cluster *kvcachev1alpha1.KVCacheCluster,
	desired client.Object,
	merge func(existing, desired client.Object) bool,
) error {
	if err := controllerutil.SetControllerReference(cluster, desired, r.Scheme); err != nil {
		return err
	}
	// Resolve the live object into the same concrete type as `desired`.
	existing := desired.DeepCopyObject().(client.Object)
	err := r.Get(ctx, client.ObjectKeyFromObject(desired), existing)
	if apierrors.IsNotFound(err) {
		return r.Create(ctx, desired)
	}
	if err != nil {
		return err
	}
	if merge(existing, desired) {
		return r.Update(ctx, existing)
	}
	return nil
}

// --- per-kind merge helpers ------------------------------------------------
//
// Each returns true iff `existing` was mutated (i.e. an Update is
// required). They scope the diff to fields the operator owns; everything
// else on `existing` is preserved.

func mergeServiceAccount(existing, _ client.Object) bool {
	// SAs are name-only here; nothing to reconcile beyond existence.
	_ = existing
	return false
}

func mergeConfigMap(existing, desired client.Object) bool {
	e := existing.(*corev1.ConfigMap)
	d := desired.(*corev1.ConfigMap)
	if reflect.DeepEqual(e.Data, d.Data) {
		return false
	}
	e.Data = d.Data
	return true
}

func mergeService(existing, desired client.Object) bool {
	e := existing.(*corev1.Service)
	d := desired.(*corev1.Service)
	changed := false
	if !reflect.DeepEqual(e.Spec.Ports, d.Spec.Ports) {
		e.Spec.Ports = d.Spec.Ports
		changed = true
	}
	if !reflect.DeepEqual(e.Spec.Selector, d.Spec.Selector) {
		e.Spec.Selector = d.Spec.Selector
		changed = true
	}
	return changed
}

func mergeStatefulSet(existing, desired client.Object) bool {
	e := existing.(*appsv1.StatefulSet)
	d := desired.(*appsv1.StatefulSet)
	changed := false
	if v := d.Annotations[onlyListedAnnotation]; e.Annotations[onlyListedAnnotation] != v {
		if v == "" {
			delete(e.Annotations, onlyListedAnnotation)
		} else {
			metav1.SetMetaDataAnnotation(&e.ObjectMeta, onlyListedAnnotation, v)
		}
		changed = true
	}
	if e.Spec.Replicas == nil || *e.Spec.Replicas != *d.Spec.Replicas {
		e.Spec.Replicas = d.Spec.Replicas
		changed = true
	}
	// Template — replace wholesale on spec drift. The K8s controller
	// will roll the pods.
	if !reflect.DeepEqual(e.Spec.Template.Spec.Containers, d.Spec.Template.Spec.Containers) ||
		!reflect.DeepEqual(e.Spec.Template.Labels, d.Spec.Template.Labels) ||
		!reflect.DeepEqual(mountedMtlsKeys(e), mountedMtlsKeys(d)) {
		// Others annotate it too: `kubectl rollout restart` does nothing else,
		// and without its annotation the pods would roll back.
		annotations := e.Spec.Template.Annotations
		e.Spec.Template = d.Spec.Template
		for k, v := range annotations {
			if _, ours := d.Spec.Template.Annotations[k]; !ours {
				metav1.SetMetaDataAnnotation(&e.Spec.Template.ObjectMeta, k, v)
			}
		}
		changed = true
	}
	return changed
}

// mountedMtlsKeys returns which keys of the mTLS Secret the pods get. None means
// every key, also the one of the CA.
func mountedMtlsKeys(sts *appsv1.StatefulSet) []corev1.KeyToPath {
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Name == mtlsVolume && v.Secret != nil {
			return v.Secret.Items
		}
	}
	return nil
}

func (r *KVCacheClusterReconciler) updateStatus(
	ctx context.Context,
	cluster *kvcachev1alpha1.KVCacheCluster,
	sts *appsv1.StatefulSet,
	mtlsLeafNotAfter time.Time,
	conditions []metav1.Condition,
) error {
	// Re-fetch the StatefulSet so .Status fields reflect what the apps
	// controller has reported (the `sts` we built is desired-state only).
	var live appsv1.StatefulSet
	if err := r.Get(ctx, client.ObjectKeyFromObject(sts), &live); client.IgnoreNotFound(err) != nil {
		return err
	}
	others := live.Name != "" && !metav1.IsControlledBy(&live, cluster)
	message := "kvstore-node StatefulSet has fewer Ready replicas than desired"
	reason := "BelowReplicaTarget"
	if others {
		err := r.notOwnedSet(ctx, cluster, &live)
		if !errors.As(err, &notOwned{}) {
			return err
		}
		reason, message = "NotOwned", err.Error()
		live.Status = appsv1.StatefulSetStatus{}
	}

	newStatus := kvcachev1alpha1.KVCacheClusterStatus{
		NodesActive:  live.Status.ReadyReplicas,
		NodesJoining: live.Status.Replicas - live.Status.ReadyReplicas,
	}
	// Etcd-backed override: when a MemberCounter is wired in, use its
	// view (it's the authoritative source). On unreachable etcd the
	// counter returns zeros and we keep the STS fallback.
	if r.Members != nil {
		if mc, err := r.Members.Count(ctx, cluster); err == nil &&
			(mc.Active+mc.Joining+mc.Draining+mc.Unreachable) > 0 {
			newStatus.NodesActive = mc.Active
			newStatus.NodesJoining = mc.Joining
			newStatus.NodesDraining = mc.Draining
			newStatus.NodesUnreachable = mc.Unreachable
		}
	}
	// Refresh a single Ready condition so kubectl prints it nicely.
	readyCondition := metav1.Condition{
		Type:    "Ready",
		Status:  metav1.ConditionFalse,
		Reason:  reason,
		Message: message,
	}
	if live.Status.ReadyReplicas == cluster.Spec.NodeReplicas &&
		cluster.Spec.NodeReplicas > 0 {
		readyCondition.Status = metav1.ConditionTrue
		readyCondition.Reason = "AllNodesReady"
		readyCondition.Message = ""
	}
	// SetStatusCondition keeps the transition time of an unchanged condition.
	newStatus.Conditions = append([]metav1.Condition{}, cluster.Status.Conditions...)
	meta.SetStatusCondition(&newStatus.Conditions, readyCondition)
	if meta.FindStatusCondition(conditions, conditionVolumesOwned) == nil {
		meta.RemoveStatusCondition(&newStatus.Conditions, conditionVolumesOwned)
	}
	for _, c := range conditions {
		meta.SetStatusCondition(&newStatus.Conditions, c)
	}

	// Surface the mTLS leaf NotAfter so operators can `kubectl get`
	// the rotation cadence at a glance.
	if !mtlsLeafNotAfter.IsZero() {
		t := metav1.NewTime(mtlsLeafNotAfter)
		newStatus.MtlsCertNotAfter = &t
	}

	// Semantic: the same instant in another time zone is equal.
	if equality.Semantic.DeepEqual(cluster.Status, newStatus) {
		return nil
	}
	cluster.Status = newStatus
	return r.Status().Update(ctx, cluster)
}

func (r *KVCacheClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&kvcachev1alpha1.KVCacheCluster{}).
		Owns(&corev1.ServiceAccount{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.Secret{}).
		Owns(&appsv1.StatefulSet{}).
		Complete(r)
}
