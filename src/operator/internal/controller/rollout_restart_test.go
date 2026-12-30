package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// `kubectl rollout restart` only sets an annotation on the pod template.
func TestRolloutRestartIsKept(t *testing.T) {
	const restartedAt = "kubectl.kubernetes.io/restartedAt"
	ctx := context.Background()
	cluster := sampleCluster()
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	get := func(suffix string) *appsv1.StatefulSet {
		t.Helper()
		var sts appsv1.StatefulSet
		key := client.ObjectKey{Namespace: cluster.Namespace, Name: childName(cluster.Name, suffix)}
		if err := cli.Get(ctx, key, &sts); err != nil {
			t.Fatalf("get %s: %v", key.Name, err)
		}
		return &sts
	}
	all := []string{"nodes", "etcd", "cp"}
	for _, suffix := range all {
		sts := get(suffix)
		sts.Spec.Template.Annotations = map[string]string{restartedAt: "now"}
		// The API server fills in defaults, so the containers never equal ours.
		sts.Spec.Template.Spec.Containers[0].TerminationMessagePolicy = corev1.TerminationMessageReadFile
		if err := cli.Update(ctx, sts); err != nil {
			t.Fatalf("update %s: %v", suffix, err)
		}
	}
	check := func(when string) {
		t.Helper()
		for _, suffix := range all {
			if got := get(suffix).Spec.Template.Annotations[restartedAt]; got != "now" {
				t.Errorf("%s: the restart of %q is undone: annotation %q", when, suffix, got)
			}
		}
	}
	reconcileOnce(t, r, cluster)
	check("after a reconcile")

	if err := cli.Get(ctx, client.ObjectKeyFromObject(cluster), cluster); err != nil {
		t.Fatal(err)
	}
	cluster.Spec.Image = "ghcr.io/stephen-pu/kvcache:new"
	if err := cli.Update(ctx, cluster); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cluster)
	if got := get("nodes").Spec.Template.Spec.Containers[0].Image; got != cluster.Spec.Image {
		t.Errorf("image %q, want %q", got, cluster.Spec.Image)
	}
	check("after an upgrade")
}
