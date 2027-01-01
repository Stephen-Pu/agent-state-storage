package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// The commands that the conditions of the cluster offer, as the API server takes them.
type deleteHint struct {
	path    string
	options metav1.DeleteOptions
}

func (h deleteHint) deletes(path string, o client.Object) bool {
	p := h.options.Preconditions
	return h.path == path && p != nil && p.UID != nil && *p.UID == o.GetUID() &&
		p.ResourceVersion != nil && *p.ResourceVersion == o.GetResourceVersion()
}

var (
	hintPattern = regexp.MustCompile(`echo '([^']*)' \| kubectl delete --raw (\S+) -f -`)
	byName      = regexp.MustCompile(`(?i)delete (pod|secret|statefulset)s?[ /]`)
)

func deleteHints(t *testing.T, message string) (hints []deleteHint) {
	t.Helper()
	if byName.MatchString(message) {
		t.Errorf("deletes whatever has the name: %s", message)
	}
	for _, m := range hintPattern.FindAllStringSubmatch(message, -1) {
		h := deleteHint{path: m[2]}
		if err := json.Unmarshal([]byte(m[1]), &h.options); err != nil {
			t.Errorf("%v: %s", err, m[1])
		}
		hints = append(hints, h)
	}
	return hints
}

func messageOf(t *testing.T, cli client.Client, c *kvcachev1alpha1.KVCacheCluster, condition string) string {
	t.Helper()
	got := meta.FindStatusCondition(liveCluster(t, cli, c).Status.Conditions, condition)
	if got == nil {
		t.Fatalf("no condition %s", condition)
	}
	return got.Message
}

// Somebody copies the command and runs it later. By then another object can have the name, or
// the same object another owner. It must not be deleted for what was true of the first.
func TestDeleteHintIsOnlyForWhatWasSeen(t *testing.T) {
	ctx := context.Background()
	a, b := sampleCluster(), sampleCluster()
	a.UID, b.UID = "uid-a", "uid-b"
	set := DesiredStatefulSet(a, true, true)
	set.UID = "uid-set"
	pod := podFrom(set, "0")
	pod.UID = "uid-pod"
	secret := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Namespace: a.Namespace, Name: MtlsSecretName(a.Name), UID: "uid-secret",
		OwnerReferences: ownedBy(a, set).OwnerReferences}}
	for path, old := range map[string]client.Object{
		"/apis/apps/v1/namespaces/kvcache/statefulsets/demo-nodes": set,
		"/api/v1/namespaces/kvcache/pods/demo-nodes-0":             pod,
		"/api/v1/namespaces/kvcache/secrets/demo-mtls":             secret,
	} {
		r, cli := newReconciler(t, b.DeepCopy())
		r.EtcdAccess = &fakeEtcdAccess{}
		live := func() client.Object {
			o := old.DeepCopyObject().(client.Object)
			if err := cli.Get(ctx, client.ObjectKeyFromObject(old), o); err != nil {
				t.Fatal(err)
			}
			return o
		}
		hint := func() deleteHint {
			reconcileOnce(t, r, b)
			m := messageOf(t, cli, b, "Ready")
			hints := deleteHints(t, m)
			if len(hints) != 1 || !hints[0].deletes(path, live()) {
				t.Fatalf("%s: %+v do not delete it: %s", path, hints, m)
			}
			for _, s := range []string{string(old.GetUID()), string(metav1.GetControllerOf(live()).UID)} {
				if !strings.Contains(m, "UID "+s) {
					t.Errorf("%s: does not name %s: %s", path, s, m)
				}
			}
			return hints[0]
		}

		if err := cli.Create(ctx, old.DeepCopyObject().(client.Object)); err != nil {
			t.Fatal(err)
		}
		first := hint()
		taken, yes := live(), true
		taken.SetOwnerReferences([]metav1.OwnerReference{{APIVersion: "v1", Kind: "ConfigMap", Name: "x", UID: "uid-x", Controller: &yes}})
		if err := cli.Update(ctx, taken); err != nil {
			t.Fatal(err)
		}
		if first.deletes(path, live()) {
			t.Errorf("%s: deletes it although it has another owner", path)
		}
		second := hint()

		if err := cli.Delete(ctx, live()); err != nil {
			t.Fatal(err)
		}
		next := old.DeepCopyObject().(client.Object)
		next.SetUID("uid-next")
		if err := cli.Create(ctx, next); err != nil {
			t.Fatal(err)
		}
		if first.deletes(path, live()) || second.deletes(path, live()) {
			t.Errorf("%s: deletes the next object with the name", path)
		}
	}
}

// The template of a StatefulSet says nothing of a pod that it has taken over.
func TestLeftStatefulSetWithAPodWithoutVolume(t *testing.T) {
	ctx := context.Background()
	a, b := sampleCluster(), sampleCluster()
	a.UID, b.UID = "uid-a", "uid-b"
	set := ownedBy(a, DesiredStatefulSet(a, true, true))
	set.UID = "uid-set"
	on, off := podFrom(set, "0"), podFrom(set, "1")
	on.Spec.Volumes = append(slices.Clone(on.Spec.Volumes), corev1.Volume{Name: agentStateVolume, VolumeSource: corev1.VolumeSource{ // as Kubernetes does
		PersistentVolumeClaim: &corev1.PersistentVolumeClaimVolumeSource{ClaimName: "agent-state-demo-nodes-0"}}})
	nobodys := off.DeepCopy()
	nobodys.OwnerReferences = nil
	ended := off.DeepCopy()
	ended.Status.Phase = corev1.PodFailed
	others := off.DeepCopy()
	others.OwnerReferences[0].UID = "uid-of-another-set"
	strange := nobodys.DeepCopy() // has the labels, but not a name that the StatefulSet gives
	strange.Name = "demo-nodes-x1"
	unlabelled := nobodys.DeepCopy()
	unlabelled.Labels = map[string]string{"kvcache.io/cluster": "demo"}
	for name, x := range map[string]struct {
		second *corev1.Pod
		loses  bool
	}{
		"without a volume": {off, true},
		"of nobody":        {nobodys, true}, // the StatefulSet takes it over
		"with a volume":    {nil, false},
		"of another name":  {strange, false}, // the StatefulSet does not take it over
		"of other labels":  {unlabelled, false},
		"that has ended":   {ended, false},
		"of another one":   {others, false}, // stays when this one goes
	} {
		for _, haveSecrets := range []bool{false, true} { // stops at the first step, or goes on
			r, cli := newReconciler(t, b.DeepCopy())
			r.EtcdAccess = &fakeEtcdAccess{}
			if haveSecrets {
				withSecrets(t, r, b)
			}
			for _, o := range []client.Object{set, on, x.second} {
				if p, ok := o.(*corev1.Pod); ok && p == nil {
					continue
				}
				if err := cli.Create(ctx, o.DeepCopyObject().(client.Object)); err != nil {
					t.Fatal(err)
				}
			}
			reconcileOnce(t, r, b)
			conditions := []string{"Ready"}
			if haveSecrets {
				conditions = append(conditions, conditionVolumesOwned)
			}
			for _, condition := range conditions {
				m := messageOf(t, cli, b, condition)
				if !strings.Contains(m, "StatefulSet demo-nodes ") || len(deleteHints(t, m)) != 1 {
					t.Errorf("pod %s: %s: %s", name, condition, m)
				}
				if got := strings.Contains(m, "no volume for sessions"); got != x.loses || got && !strings.Contains(m, ": demo-nodes-1. ") {
					t.Errorf("pod %s: %s: says that its sessions are lost: %v, want %v: %s", name, condition, got, x.loses, m)
				}
				if strings.Contains(m, "demo-nodes-0") {
					t.Errorf("pod %s: %s: the other one has a volume: %s", name, condition, m)
				}
			}
		}
	}
}

// A left etcd does not take the nodes with it.
func TestLeftEtcdDoesNotWarnOfSessions(t *testing.T) {
	a, b := sampleCluster(), sampleCluster()
	a.UID, b.UID = "uid-a", "uid-b"
	etcd := ownedBy(a, DesiredEtcdStatefulSet(a, true))
	etcd.UID = "uid-etcd"
	node := podFrom(DesiredStatefulSet(a, false, true), "0")
	node.OwnerReferences = nil
	r, cli := newReconciler(t, b, etcd, node)
	r.EtcdAccess = &fakeEtcdAccess{}
	reconcileOnce(t, r, b)
	if m := messageOf(t, cli, b, "Ready"); !strings.HasPrefix(m, "StatefulSet demo-etcd ") || strings.Contains(m, "no volume for sessions") {
		t.Error(m)
	}
}

func TestLongListOfPodsIsCut(t *testing.T) {
	var pods []string
	for i := range 1000 {
		pods = append(pods, fmt.Sprintf("demo-nodes-%d", i))
	}
	if m := losesSessions(pods); !strings.Contains(m, "demo-nodes-19, and 980 more. ") || strings.Contains(m, "demo-nodes-20") {
		t.Error(m)
	}
	if m := losesSessions(pods[:20]); !strings.HasSuffix(m, "demo-nodes-19. ") {
		t.Error(m)
	}
}

func podFrom(set *appsv1.StatefulSet, n string) *corev1.Pod {
	return &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: set.Namespace, Name: set.Name + "-" + n, Labels: set.Spec.Template.Labels,
		UID:             types.UID("uid-pod-" + n),
		OwnerReferences: []metav1.OwnerReference{*metav1.NewControllerRef(set, appsv1.SchemeGroupVersion.WithKind("StatefulSet"))}},
		Spec: *set.Spec.Template.Spec.DeepCopy(), Status: corev1.PodStatus{Phase: corev1.PodRunning}}
}
