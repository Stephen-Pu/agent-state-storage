// A volume with agent session state outlives its cluster, and Kubernetes gives
// it to whatever StatefulSet has the same name next. These tests check that a
// cluster opens only volumes that it created or was told to take over.
package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const ownerKey = "kvcache.io/cluster-uid"

// clusterB replaces an earlier cluster A of the same name.
func clusterB(replicas int32, takeover ...kvcachev1alpha1.AgentStateVolume) *kvcachev1alpha1.KVCacheCluster {
	c := sampleCluster()
	c.UID = "uid-b"
	c.Spec.NodeReplicas = replicas
	if takeover != nil {
		c.Spec.AgentState = &kvcachev1alpha1.AgentStateSpec{
			Takeover: &kvcachev1alpha1.AgentStateTakeover{ClusterUID: c.UID, Volumes: takeover}}
	}
	return c
}

func claimName(ordinal int) string { return fmt.Sprintf("agent-state-demo-nodes-%d", ordinal) }

// claim is the volume of one node; its UID is "claim-<ordinal>".
func claim(ordinal int, owner string) *corev1.PersistentVolumeClaim {
	c := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
		Name: claimName(ordinal), Namespace: "kvcache", UID: types.UID(fmt.Sprintf("claim-%d", ordinal))}}
	if owner != "" {
		c.Annotations = map[string]string{ownerKey: owner}
	}
	return c
}

func fromA(ordinal int) kvcachev1alpha1.AgentStateVolume {
	return kvcachev1alpha1.AgentStateVolume{
		ClaimUID: types.UID(fmt.Sprintf("claim-%d", ordinal)), FromClusterUID: "uid-a"}
}

func ownerOf(t *testing.T, cli client.Client, ordinal int) string {
	t.Helper()
	var c corev1.PersistentVolumeClaim
	if err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: claimName(ordinal)}, &c); err != nil {
		t.Fatal(err)
	}
	return c.Annotations[ownerKey]
}

func nodesExist(t *testing.T, cli client.Client) bool {
	t.Helper()
	err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: "demo-nodes"}, &appsv1.StatefulSet{})
	if client.IgnoreNotFound(err) != nil {
		t.Fatal(err)
	}
	return err == nil
}

func ownership(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster) metav1.Condition {
	t.Helper()
	got := meta.FindStatusCondition(liveCluster(t, cli, c).Status.Conditions, "AgentStateVolumesOwned")
	if got == nil {
		return metav1.Condition{Reason: "no condition"}
	}
	return *got
}

func expectHeld(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster, inMessage ...string) {
	t.Helper()
	got := ownership(t, cli, c)
	if got.Status != metav1.ConditionFalse {
		t.Errorf("condition = %+v, want False", got)
	}
	for _, s := range inMessage {
		if !strings.Contains(got.Message, s) {
			t.Errorf("message lacks %q: %s", s, got.Message)
		}
	}
}

func expectOwned(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster) {
	t.Helper()
	if got := ownership(t, cli, c); got.Status != metav1.ConditionTrue {
		t.Errorf("condition = %+v, want True", got)
	}
}

func change(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster, f func(*kvcachev1alpha1.KVCacheClusterSpec)) {
	t.Helper()
	live := liveCluster(t, cli, c)
	f(&live.Spec)
	if err := cli.Update(context.Background(), live); err != nil {
		t.Fatal(err)
	}
}

func TestNewVolumesRecordTheirCluster(t *testing.T) {
	b := clusterB(2)
	r, cli := newReconciler(t, b)
	reconcileOnce(t, r, b)
	if got := stateClaim(t, liveNodes(t, cli, b)).Annotations[ownerKey]; got != "uid-b" {
		t.Errorf("claim template records %q, want uid-b", got)
	}
	expectOwned(t, cli, b)
}

func TestVolumeOfAnotherClusterIsNotOpened(t *testing.T) {
	b := clusterB(1)
	r, cli := newReconciler(t, b, claim(0, "uid-a"))
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)})
	if err != nil {
		t.Fatal(err)
	}
	if nodesExist(t, cli) {
		t.Error("nodes were started on the volume of another cluster")
	}
	if got := ownerOf(t, cli, 0); got != "uid-a" {
		t.Errorf("volume now records %q", got)
	}
	expectHeld(t, cli, b, claimName(0), "claim-0", "uid-a", "uid-b")
	// Nothing tells the operator when someone deletes the old volume.
	if res.RequeueAfter > time.Minute {
		t.Errorf("next look in %s", res.RequeueAfter)
	}
	if err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: "demo-etcd"}, &appsv1.StatefulSet{}); err != nil {
		t.Errorf("etcd must not wait for the volumes: %v", err)
	}
}

func TestVolumeWithoutRecordIsNotOpened(t *testing.T) {
	b := clusterB(1)
	restored := claim(0, "")
	restored.Spec.DataSource = &corev1.TypedLocalObjectReference{Kind: "VolumeSnapshot", Name: "backup-of-a"}
	r, cli := newReconciler(t, b, restored)
	reconcileOnce(t, r, b)
	if nodesExist(t, cli) {
		t.Error("nodes were started on a volume of unknown origin")
	}
	if got := ownerOf(t, cli, 0); got != "" {
		t.Errorf("volume was recorded for %q without confirmation", got)
	}
	expectHeld(t, cli, b, claimName(0), "claim-0", "VolumeSnapshot/backup-of-a")
}

func TestTakeoverCoversOnlyTheNamedVolumes(t *testing.T) {
	b := clusterB(1, fromA(0))
	r, cli := newReconciler(t, b, claim(0, "uid-a"), claim(1, "uid-a"), claim(2, ""))
	reconcileOnce(t, r, b)
	if !nodesExist(t, cli) || ownerOf(t, cli, 0) != "uid-b" {
		t.Fatalf("takeover of volume 0 did not work, it records %q", ownerOf(t, cli, 0))
	}
	expectOwned(t, cli, b)

	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas, s.Image = 3, "next" })
	reconcileOnce(t, r, b)
	sts := liveNodes(t, cli, b)
	if *sts.Spec.Replicas != 1 {
		t.Errorf("scaled to %d onto unconfirmed volumes", *sts.Spec.Replicas)
	}
	if sts.Spec.Template.Spec.Containers[0].Image == "next" {
		t.Error("running nodes were restarted while volumes need confirmation")
	}
	if a, b := ownerOf(t, cli, 1), ownerOf(t, cli, 2); a != "uid-a" || b != "" {
		t.Errorf("unnamed volumes changed: %q, %q", a, b)
	}
	expectHeld(t, cli, b, claimName(1), claimName(2))
	if strings.Contains(ownership(t, cli, b).Message, claimName(0)) {
		t.Error("message lists a volume that is fine")
	}

	// Going back to one node leaves nothing to confirm.
	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas = 1 })
	reconcileOnce(t, r, b)
	expectOwned(t, cli, b)
	if got := liveNodes(t, cli, b).Spec.Template.Spec.Containers[0].Image; got != "next" {
		t.Errorf("image = %s, want next", got)
	}
}

// Holding the node rollout must not also hold renewal of the mTLS Secret.
// Whether a running node reloads it is tested separately from the operator.
func TestBlockedScaleOutStillRotatesLeaf(t *testing.T) {
	ctx := context.Background()
	b := clusterB(1)
	r, cli := newReconciler(t, b, claim(0, "uid-b"), claim(1, "uid-a"))
	reconcileOnce(t, r, b)
	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas, s.Image = 2, "next" })
	reconcileOnce(t, r, b)
	expectHeld(t, cli, b, claimName(1))

	key := client.ObjectKey{Namespace: b.Namespace, Name: MtlsSecretName(b.Name)}
	var secret corev1.Secret
	if err := cli.Get(ctx, key, &secret); err != nil {
		t.Fatal(err)
	}
	ca := secret.Data[mtlsKeyCACert]
	leaf, leafKey := mintShortLivedLeaf(t, b, ca, secret.Data[mtlsKeyCAKey], 30*time.Minute)
	secret.Data[mtlsKeyTLSCert], secret.Data[mtlsKeyTLSKey] = leaf, leafKey
	if err := cli.Update(ctx, &secret); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, b)
	var rotated corev1.Secret
	if err := cli.Get(ctx, key, &rotated); err != nil {
		t.Fatal(err)
	}
	cert := rotated.Data[mtlsKeyTLSCert]
	if !bytes.Equal(ca, rotated.Data[mtlsKeyCACert]) || bytes.Equal(leaf, cert) {
		t.Fatal("expected a new leaf under the original CA")
	}
	if _, err := tls.X509KeyPair(cert, rotated.Data[mtlsKeyTLSKey]); err != nil {
		t.Fatal(err)
	}
	until, err := parseLeafNotAfter(cert)
	if err != nil || time.Until(until) < time.Hour {
		t.Fatalf("renewed certificate expires at %v: %v", until, err)
	}
	expectHeld(t, cli, b, claimName(1))
	sts := liveNodes(t, cli, b)
	if *sts.Spec.Replicas != 1 || sts.Spec.Template.Spec.Containers[0].Image != b.Spec.Image || ownerOf(t, cli, 1) != "uid-a" {
		t.Error("renewal must not unblock rollout or take over the other volume")
	}
}

func TestTakeoverIsVoid(t *testing.T) {
	recreated := clusterB(1, fromA(0))
	recreated.UID = "uid-c" // same manifest, takeover still names uid-b
	otherVolume := clusterB(1, kvcachev1alpha1.AgentStateVolume{ClaimUID: "replaced", FromClusterUID: "uid-a"})
	otherSource := clusterB(1, kvcachev1alpha1.AgentStateVolume{ClaimUID: "claim-0", FromClusterUID: "uid-x"})
	noSource := clusterB(1, kvcachev1alpha1.AgentStateVolume{ClaimUID: "claim-0"})
	for name, c := range map[string]*kvcachev1alpha1.KVCacheCluster{
		"for a later cluster of the same name": recreated,
		"for a claim that was replaced":        otherVolume,
		"with another source":                  otherSource,
		"without the source":                   noSource,
	} {
		t.Run(name, func(t *testing.T) {
			r, cli := newReconciler(t, c, claim(0, "uid-a"))
			reconcileOnce(t, r, c)
			if nodesExist(t, cli) || ownerOf(t, cli, 0) != "uid-a" {
				t.Errorf("volume was taken over, it records %q", ownerOf(t, cli, 0))
			}
			expectHeld(t, cli, c, claimName(0))
		})
	}
}

func TestVolumeWithoutRecordCanBeClaimed(t *testing.T) {
	b := clusterB(1, kvcachev1alpha1.AgentStateVolume{ClaimUID: "claim-0"})
	r, cli := newReconciler(t, b, claim(0, ""))
	reconcileOnce(t, r, b)
	if !nodesExist(t, cli) || ownerOf(t, cli, 0) != "uid-b" {
		t.Errorf("volume was not claimed, it records %q", ownerOf(t, cli, 0))
	}
}

func TestInterruptedTakeoverContinues(t *testing.T) {
	b := clusterB(3, fromA(0), fromA(1), fromA(2))
	updates, stopAt := 0, 2
	cli := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&kvcachev1alpha1.KVCacheCluster{}).
		WithObjects(b, claim(0, "uid-a"), claim(1, "uid-a"), claim(2, "uid-a")).
		WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if _, ok := o.(*corev1.PersistentVolumeClaim); ok {
				if updates++; updates == stopAt {
					return errors.New("operator interrupted")
				}
			}
			return c.Update(ctx, o, opts...)
		}}).Build()
	r := &KVCacheClusterReconciler{Client: cli, Scheme: newScheme(t)}
	if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)}); err == nil {
		t.Fatal("the failure was swallowed")
	}
	if nodesExist(t, cli) {
		t.Error("nodes were started with part of the volumes")
	}
	if got := ownerOf(t, cli, 0) + ownerOf(t, cli, 1) + ownerOf(t, cli, 2); got != "uid-buid-auid-a" {
		t.Fatalf("records after the interruption: %s", got)
	}

	// Volume 2 is replaced meanwhile: the confirmation was for the old one.
	if err := cli.Delete(context.Background(), claim(2, "")); err != nil {
		t.Fatal(err)
	}
	other := claim(2, "uid-a")
	other.UID = "claim-2-replaced"
	if err := cli.Create(context.Background(), other); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, b)
	if nodesExist(t, cli) || ownerOf(t, cli, 1) != "uid-a" || ownerOf(t, cli, 2) != "uid-a" {
		t.Errorf("continued with a replaced volume: %s %s", ownerOf(t, cli, 1), ownerOf(t, cli, 2))
	}
	expectHeld(t, cli, b, claimName(2), "claim-2-replaced")

	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.AgentState.Takeover.Volumes[2].ClaimUID = "claim-2-replaced"
	})
	reconcileOnce(t, r, b)
	if got := ownerOf(t, cli, 0) + ownerOf(t, cli, 1) + ownerOf(t, cli, 2); got != "uid-buid-buid-b" || !nodesExist(t, cli) {
		t.Errorf("takeover did not finish: %s", got)
	}
}

func oldWriter(ordinal int) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "old-writer", Namespace: "kvcache"},
		Spec: corev1.PodSpec{Volumes: []corev1.Volume{{Name: "v", VolumeSource: corev1.VolumeSource{
			PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: claimName(ordinal)}}}}},
	}
}

func TestVolumeInUseIsNotTakenOver(t *testing.T) {
	b := clusterB(1, fromA(0))
	writer := oldWriter(0)
	r, cli := newReconciler(t, b, claim(0, "uid-a"), writer)
	reconcileOnce(t, r, b)
	if nodesExist(t, cli) || ownerOf(t, cli, 0) != "uid-a" {
		t.Error("a volume that another pod uses was taken over")
	}
	expectHeld(t, cli, b, "old-writer")

	if err := cli.Delete(context.Background(), writer); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, b)
	if !nodesExist(t, cli) || ownerOf(t, cli, 0) != "uid-b" {
		t.Error("the takeover did not continue after the pod was gone")
	}
}

// A retry may see the pod disappear through APIReader while the informer
// still has the earlier takeover request. Only the current request counts.
func TestTakeoverWithdrawnWhileVolumeInUse(t *testing.T) {
	b := clusterB(1, fromA(1))
	writer := oldWriter(1)
	r, cli := newReconciler(t, b, claim(0, "uid-b"), claim(1, "uid-a"), writer)
	reconcileOnce(t, r, b)
	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas = 2 })
	reconcileOnce(t, r, b)
	expectHeld(t, cli, b, writer.Name)

	cached := liveCluster(t, cli, b)
	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.AgentState.Takeover = nil })
	if err := cli.Delete(context.Background(), writer); err != nil {
		t.Fatal(err)
	}
	r.Client = &staleClusterClient{Client: cli, cached: cached}
	r.APIReader = cli
	res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(b)})
	if err != nil || !res.Requeue {
		t.Fatalf("want a fresh plan, got %+v, %v", res, err)
	}
	if got := ownerOf(t, cli, 1); got != "uid-a" {
		t.Errorf("withdrawn takeover changed owner to %q", got)
	}
	if got := *liveNodes(t, cli, b).Spec.Replicas; got != 1 {
		t.Errorf("scaled to %d after withdrawal", got)
	}

	r.Client = cli
	reconcileOnce(t, r, b)
	expectHeld(t, cli, b, claimName(1), "uid-a")
}

func TestTakeoverWithdrawnBetweenClaims(t *testing.T) {
	b := clusterB(2, fromA(0), fromA(1))
	cli := fake.NewClientBuilder().WithScheme(newScheme(t)).
		WithStatusSubresource(&kvcachev1alpha1.KVCacheCluster{}).
		WithObjects(b, claim(0, "uid-a"), claim(1, "uid-a")).
		WithInterceptorFuncs(interceptor.Funcs{Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if err := c.Update(ctx, o, opts...); err != nil {
				return err
			}
			if pvc, ok := o.(*corev1.PersistentVolumeClaim); ok && pvc.Name == claimName(0) {
				change(t, c, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.AgentState.Takeover = nil })
			}
			return nil
		}}).Build()
	r := &KVCacheClusterReconciler{Client: cli, Scheme: newScheme(t)}
	reconcileOnce(t, r, b)
	reconcileOnce(t, r, b)
	if ownerOf(t, cli, 0) != "uid-b" || ownerOf(t, cli, 1) != "uid-a" || nodesExist(t, cli) {
		t.Error("withdrawal must leave completed claims alone and stop before the next one")
	}
	expectHeld(t, cli, b, claimName(1), "uid-a")
}

func TestDeletingClusterDoesNotTakeOver(t *testing.T) {
	b := clusterB(1, fromA(0))
	now := metav1.Now()
	b.DeletionTimestamp = &now
	b.Finalizers = []string{"kvcache.io/test"}
	r, cli := newReconciler(t, b, claim(0, "uid-a"))
	reconcileOnce(t, r, b)
	if nodesExist(t, cli) || ownerOf(t, cli, 0) != "uid-a" {
		t.Error("deleting cluster took over a volume or started nodes")
	}
}

type staleClusterClient struct {
	client.Client
	cached *kvcachev1alpha1.KVCacheCluster
}

func (c *staleClusterClient) Get(ctx context.Context, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
	if dst, ok := obj.(*kvcachev1alpha1.KVCacheCluster); ok && key == client.ObjectKeyFromObject(c.cached) {
		c.cached.DeepCopyInto(dst)
		return nil
	}
	return c.Client.Get(ctx, key, obj, opts...)
}

// A StatefulSet of cluster A can outlive A: for a moment while Kubernetes
// cleans up, or for good after `kubectl delete --cascade=orphan`.
func TestStatefulSetOfAnotherClusterIsLeftAlone(t *testing.T) {
	a := clusterB(1)
	a.UID = "uid-a"
	left := DesiredStatefulSet(a, true, false)
	b := clusterB(3)
	r, cli := newReconciler(t, b)
	withSecrets(t, r, b)
	if err := cli.Create(context.Background(), left); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, b)
	sts := liveNodes(t, cli, b)
	if *sts.Spec.Replicas != 1 || len(sts.OwnerReferences) != 0 {
		t.Errorf("changed: replicas %d, owners %v", *sts.Spec.Replicas, sts.OwnerReferences)
	}
	expectHeld(t, cli, b, "kubectl delete --raw /apis/apps/v1/namespaces/kvcache/statefulsets/demo-nodes -f -")
}

// Stopping the nodes is how one looks into a wrong volume, so the operator
// must not start them again.
func TestStoppedNodesStayStoppedWhileUnconfirmed(t *testing.T) {
	b := clusterB(2)
	r, cli := newReconciler(t, b)
	reconcileOnce(t, r, b)
	for i, owner := range []string{"", "uid-b"} {
		if err := cli.Create(context.Background(), claim(i, owner)); err != nil {
			t.Fatal(err)
		}
	}
	zero := int32(0)
	sts := liveNodes(t, cli, b)
	sts.Spec.Replicas = &zero
	if err := cli.Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, b)
	if got := *liveNodes(t, cli, b).Spec.Replicas; got != 0 {
		t.Errorf("replicas = %d, want 0", got)
	}
	expectHeld(t, cli, b, claimName(0), "kubectl -n kvcache scale statefulset demo-nodes --replicas=0")

	// Fewer nodes is always allowed.
	*sts.Spec.Replicas = 2
	if err := cli.Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas = 1 })
	reconcileOnce(t, r, b)
	if got := *liveNodes(t, cli, b).Spec.Replicas; got != 1 {
		t.Errorf("replicas = %d, want 1", got)
	}
}

func TestInMemoryClusterIgnoresOldVolumes(t *testing.T) {
	off := false
	b := clusterB(1)
	b.Spec.AgentState = &kvcachev1alpha1.AgentStateSpec{Enabled: &off}
	r, cli := newReconciler(t, b, claim(0, "uid-a"))
	reconcileOnce(t, r, b)
	if !nodesExist(t, cli) {
		t.Error("nodes were not started")
	}
	if c := ownership(t, cli, b); c.Reason != "no condition" {
		t.Errorf("unexpected condition %+v", c)
	}
}

func TestInMemoryClusterHasNoVolumeCondition(t *testing.T) {
	b := clusterB(1)
	r, cli := newReconciler(t, b)
	reconcileOnce(t, r, b)
	expectOwned(t, cli, b)

	if err := cli.Delete(context.Background(), liveNodes(t, cli, b)); err != nil {
		t.Fatal(err)
	}
	off := false
	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.AgentState = &kvcachev1alpha1.AgentStateSpec{Enabled: &off}
	})
	reconcileOnce(t, r, b)
	if got := ownership(t, cli, b); got.Type != "" {
		t.Errorf("a cluster without volumes reports %s/%s", got.Status, got.Reason)
	}
}
