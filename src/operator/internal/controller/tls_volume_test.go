package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// Whoever has the CA key can make a certificate for any tenant. Only the
// operator needs it, so no pod gets it.
func TestPodsDoNotGetTheCAKey(t *testing.T) {
	cluster := sampleCluster()
	// Otherwise etcd has its own CA: see TestNewClusterHasEtcdWithAccessControl.
	cluster.Spec.Etcd = &kvcachev1alpha1.EtcdSpec{AccessControl: "Disabled"}
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	var all appsv1.StatefulSetList
	if err := cli.List(context.Background(), &all, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatal(err)
	}
	if len(all.Items) != 3 {
		t.Fatalf("want nodes, etcd and control plane, got %d StatefulSets", len(all.Items))
	}
	for _, sts := range all.Items {
		files := map[string]string{}
		for _, v := range sts.Spec.Template.Spec.Volumes {
			if v.Secret == nil || v.Secret.SecretName != MtlsSecretName(cluster.Name) {
				continue
			}
			for _, item := range v.Secret.Items { // none means every key
				files[item.Key] = item.Path
			}
		}
		want := map[string]string{"ca.crt": "ca.crt", "tls.crt": "tls.crt", "tls.key": "tls.key"}
		if len(files) != len(want) {
			t.Errorf("%s: files %v, want %v", sts.Name, files, want)
		}
		for key, path := range want {
			if files[key] != path {
				t.Errorf("%s: %s is mounted as %q", sts.Name, key, files[key])
			}
		}
	}
}

// Pods made by an earlier operator lose the key too, even when nothing else in
// the pod changes.
func TestUpgradeTakesTheCAKeyAway(t *testing.T) {
	ctx, cluster := context.Background(), sampleCluster()
	cluster.Spec.Etcd = &kvcachev1alpha1.EtcdSpec{AccessControl: "Disabled"}
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	var all appsv1.StatefulSetList
	if err := cli.List(ctx, &all, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatal(err)
	}
	for i := range all.Items {
		for _, v := range all.Items[i].Spec.Template.Spec.Volumes {
			if v.Name == mtlsVolume {
				v.Secret.Items = nil // as before: every key
			}
		}
		if err := cli.Update(ctx, &all.Items[i]); err != nil {
			t.Fatal(err)
		}
	}
	reconcileOnce(t, r, cluster)

	versions := map[string]string{}
	if err := cli.List(ctx, &all, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatal(err)
	}
	for _, sts := range all.Items {
		versions[sts.Name] = sts.ResourceVersion
		for _, v := range sts.Spec.Template.Spec.Volumes {
			if v.Name == mtlsVolume && len(v.Secret.Items) != 3 {
				t.Errorf("%s still mounts %v", sts.Name, v.Secret.Items)
			}
		}
	}

	reconcileOnce(t, r, cluster)
	if err := cli.List(ctx, &all, client.InNamespace(cluster.Namespace)); err != nil {
		t.Fatal(err)
	}
	for _, sts := range all.Items {
		if sts.ResourceVersion != versions[sts.Name] {
			t.Errorf("%s changes again without a reason", sts.Name)
		}
	}
}

// A node that waits for a volume to be confirmed is not restarted for this.
func TestHeldNodesKeepTheirMountUntilConfirmed(t *testing.T) {
	ctx, b := context.Background(), clusterB(1)
	r, cli := newReconciler(t, b, claim(0, "uid-b"), claim(1, "uid-a"))
	reconcileOnce(t, r, b)
	sts := liveNodes(t, cli, b)
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Name == mtlsVolume {
			v.Secret.Items = nil
		}
	}
	if err := cli.Update(ctx, sts); err != nil {
		t.Fatal(err)
	}

	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas = 2 })
	reconcileOnce(t, r, b)
	expectHeld(t, cli, b, claimName(1))
	if got := mountedMtlsKeys(liveNodes(t, cli, b)); got != nil {
		t.Errorf("the pods of a held cluster changed: %v", got)
	}

	change(t, cli, b, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas = 1 })
	reconcileOnce(t, r, b)
	if got := mountedMtlsKeys(liveNodes(t, cli, b)); len(got) != 3 {
		t.Errorf("after the confirmation the pods mount %v", got)
	}
}
