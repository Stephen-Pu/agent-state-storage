package controller

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Whoever has the CA key can make a certificate for any tenant. Only the
// operator needs it, so no pod gets it.
func TestPodsDoNotGetTheCAKey(t *testing.T) {
	cluster := sampleCluster()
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
