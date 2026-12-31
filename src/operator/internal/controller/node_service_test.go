package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// podsOf returns the labels of the pods of each StatefulSet, by its suffix.
func podsOf(t *testing.T, cli client.Client, cluster *kvcachev1alpha1.KVCacheCluster) map[string]labels.Set {
	t.Helper()
	out := map[string]labels.Set{}
	for _, suffix := range []string{"nodes", "etcd", "cp"} {
		var sts appsv1.StatefulSet
		if err := cli.Get(context.Background(),
			client.ObjectKey{Namespace: cluster.Namespace, Name: childName(cluster.Name, suffix)}, &sts); err != nil {
			t.Fatal(err)
		}
		out[suffix] = sts.Spec.Template.Labels
	}
	return out
}

func nodeSelector(t *testing.T, cli client.Client, cluster *kvcachev1alpha1.KVCacheCluster) labels.Selector {
	t.Helper()
	var svc corev1.Service
	if err := cli.Get(context.Background(),
		client.ObjectKey{Namespace: cluster.Namespace, Name: childName(cluster.Name, "nodes")}, &svc); err != nil {
		t.Fatal(err)
	}
	return labels.SelectorFromSet(svc.Spec.Selector)
}

func TestNodeServiceSelectsOnlyNodes(t *testing.T) {
	cluster := sampleCluster()
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)
	s, pods := nodeSelector(t, cli, cluster), podsOf(t, cli, cluster)
	if !s.Matches(pods["nodes"]) || s.Matches(pods["etcd"]) || s.Matches(pods["cp"]) {
		t.Errorf("selector %v must match only %v", s, pods["nodes"])
	}
}

// Node pods made by an earlier operator have no component label. They must stay
// reachable by name until the last one is replaced.
func TestNodeServiceKeepsOldPodsUntilTheyAreReplaced(t *testing.T) {
	ctx, cluster := context.Background(), sampleCluster()
	old := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
		Name: "demo-nodes-0", Namespace: cluster.Namespace, Labels: labelsFor(cluster)}}
	sts := ownedBy(cluster, DesiredStatefulSet(cluster, false, false))
	sts.Spec.Template.Labels = labelsFor(cluster)
	r, cli := newReconciler(t, cluster, old, sts)
	reconcileOnce(t, r, cluster)
	if s := nodeSelector(t, cli, cluster); !s.Matches(labels.Set(old.Labels)) {
		t.Errorf("selector %v leaves out a running node", s)
	}
	if got := podsOf(t, cli, cluster)["nodes"]; got["app.kubernetes.io/component"] == "" {
		t.Errorf("new node pods get labels %v", got)
	}

	if err := cli.Delete(ctx, old); err != nil {
		t.Fatal(err)
	}
	for suffix, l := range podsOf(t, cli, cluster) {
		pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{
			Name: "demo-" + suffix + "-0", Namespace: cluster.Namespace, Labels: l}}
		if err := cli.Create(ctx, pod); err != nil {
			t.Fatal(err)
		}
	}
	reconcileOnce(t, r, cluster)
	if s := nodeSelector(t, cli, cluster); s.Matches(podsOf(t, cli, cluster)["etcd"]) {
		t.Errorf("selector %v still matches etcd", s)
	}
}
