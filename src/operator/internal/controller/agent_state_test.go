// Agent session state (agentstate.v1) must survive a pod restart.
package controller

import (
	"context"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/yaml"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

func claimTemplate(sts *appsv1.StatefulSet, name string) *corev1.PersistentVolumeClaim {
	for i := range sts.Spec.VolumeClaimTemplates {
		if sts.Spec.VolumeClaimTemplates[i].Name == name {
			return &sts.Spec.VolumeClaimTemplates[i]
		}
	}
	return nil
}

func liveNodes(t *testing.T, cli client.Client, cluster *kvcachev1alpha1.KVCacheCluster) *appsv1.StatefulSet {
	t.Helper()
	var sts appsv1.StatefulSet
	key := client.ObjectKey{Name: childName(cluster.Name, "nodes"), Namespace: cluster.Namespace}
	if err := cli.Get(context.Background(), key, &sts); err != nil {
		t.Fatalf("node StatefulSet: %v", err)
	}
	return &sts
}

func liveCluster(t *testing.T, cli client.Client, cluster *kvcachev1alpha1.KVCacheCluster) *kvcachev1alpha1.KVCacheCluster {
	t.Helper()
	var got kvcachev1alpha1.KVCacheCluster
	if err := cli.Get(context.Background(), client.ObjectKeyFromObject(cluster), &got); err != nil {
		t.Fatalf("cluster: %v", err)
	}
	return &got
}

// stateClaim returns the claim behind the directory the node is told to keep
// agent state in, or nil when the node keeps it in memory. It fails on
// anything in between: a pod with a dangling mount is never created.
func stateClaim(t *testing.T, sts *appsv1.StatefulSet) *corev1.PersistentVolumeClaim {
	t.Helper()
	c := sts.Spec.Template.Spec.Containers[0]
	dir := ""
	for i, a := range c.Args {
		if a == "--state-dir" {
			dir = c.Args[i+1]
		}
	}
	for _, m := range c.VolumeMounts {
		if dir != "" && m.MountPath == dir {
			claim := claimTemplate(sts, m.Name)
			if claim == nil {
				t.Fatalf("state directory %s is not on a claim (volume %q)", dir, m.Name)
			}
			return claim
		}
		if m.Name == "agent-state" {
			t.Fatalf("agent-state is mounted at %s, but --state-dir is %q", m.MountPath, dir)
		}
	}
	if dir != "" {
		t.Fatalf("state directory %s is not on a volume", dir)
	}
	return nil
}

func persistence(t *testing.T, cli client.Client, cluster *kvcachev1alpha1.KVCacheCluster) metav1.Condition {
	t.Helper()
	c := meta.FindStatusCondition(liveCluster(t, cli, cluster).Status.Conditions, "AgentStatePersistent")
	if c == nil {
		t.Fatal("no AgentStatePersistent condition")
	}
	return *c
}

func TestAgentStateIsKeptOnAVolumeByDefault(t *testing.T) {
	cluster := sampleCluster()
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	claim := stateClaim(t, liveNodes(t, cli, cluster))
	if claim == nil {
		t.Fatal("agent state is in memory only")
	}
	if got := claim.Spec.Resources.Requests.Storage().String(); got != "10Gi" {
		t.Errorf("size = %s, want 10Gi", got)
	}
	if claim.Spec.StorageClassName != nil {
		t.Errorf("storage class = %q, want the default of the Kubernetes cluster", *claim.Spec.StorageClassName)
	}
	if c := persistence(t, cli, cluster); c.Status != metav1.ConditionTrue {
		t.Errorf("condition = %+v, want True", c)
	}
}

func TestAgentStateVolumeCanBeConfigured(t *testing.T) {
	class := "fast"
	cluster := sampleCluster()
	cluster.Spec.AgentState = &kvcachev1alpha1.AgentStateSpec{StorageBytes: "50Gi", StorageClassName: &class}
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	claim := stateClaim(t, liveNodes(t, cli, cluster))
	if claim == nil {
		t.Fatal("agent state is in memory only")
	}
	if got := claim.Spec.Resources.Requests.Storage().String(); got != "50Gi" {
		t.Errorf("size = %s, want 50Gi", got)
	}
	if claim.Spec.StorageClassName == nil || *claim.Spec.StorageClassName != class {
		t.Errorf("storage class = %v, want %s", claim.Spec.StorageClassName, class)
	}
}

func TestAgentStateCanBeKeptInMemory(t *testing.T) {
	off := false
	cluster := sampleCluster()
	cluster.Spec.AgentState = &kvcachev1alpha1.AgentStateSpec{Enabled: &off}
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	if claim := stateClaim(t, liveNodes(t, cli, cluster)); claim != nil {
		t.Errorf("unexpected claim %s", claim.Name)
	}
	if c := persistence(t, cli, cluster); c.Status != metav1.ConditionFalse || c.Reason != "Disabled" {
		t.Errorf("condition = %+v, want False/Disabled", c)
	}
}

// Kubernetes does not allow a claim template to be added to a StatefulSet. A
// cluster created before this feature must keep running, say that its state is
// in memory only, and get the volume once its StatefulSet is recreated.
func TestClusterFromOlderOperatorKeepsRunning(t *testing.T) {
	off := false
	cluster := sampleCluster()
	cluster.Spec.AgentState = &kvcachev1alpha1.AgentStateSpec{Enabled: &off}
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)

	upgraded := liveCluster(t, cli, cluster)
	upgraded.Spec.AgentState = nil
	upgraded.Spec.Image = "ghcr.io/stephen-pu/kvcache:next"
	if err := cli.Update(context.Background(), upgraded); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cluster)

	sts := liveNodes(t, cli, cluster)
	if claim := stateClaim(t, sts); claim != nil {
		t.Errorf("claim template %s was added to an existing StatefulSet", claim.Name)
	}
	if got := sts.Spec.Template.Spec.Containers[0].Image; got != upgraded.Spec.Image {
		t.Errorf("image = %s: other changes must still be applied", got)
	}
	reconcileOnce(t, r, cluster) // for the StatefulSet that it has just changed
	c := persistence(t, cli, cluster)
	if c.Status != metav1.ConditionFalse || c.Reason != "StatefulSetHasNoVolume" {
		t.Errorf("condition = %+v, want False/StatefulSetHasNoVolume", c)
	}
	// Not with --cascade=orphan: the new StatefulSet cannot replace pods that
	// lack the volume, so they would keep running without it.
	if h := deleteHints(t, c.Message); len(h) != 1 || !h[0].deletes("/apis/apps/v1/namespaces/kvcache/statefulsets/demo-nodes", sts) ||
		strings.Contains(c.Message, "Orphan") {
		t.Errorf("message does not say how to add the volume: %s", c.Message)
	}

	if err := cli.Delete(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	reconcileOnce(t, r, cluster)
	if stateClaim(t, liveNodes(t, cli, cluster)) == nil {
		t.Error("the recreated StatefulSet has no state volume")
	}
	if c := persistence(t, cli, cluster); c.Status != metav1.ConditionTrue {
		t.Errorf("condition = %+v, want True", c)
	}
}

// Every status write wakes the reconciler up again, so writing an unchanged
// status makes it run forever.
func TestUnchangedStatusIsNotWritten(t *testing.T) {
	cluster := sampleCluster()
	r, cli := newReconciler(t, cluster)
	reconcileOnce(t, r, cluster)
	before := liveCluster(t, cli, cluster).ResourceVersion
	time.Sleep(1100 * time.Millisecond) // conditions have a resolution of 1 s
	reconcileOnce(t, r, cluster)
	if after := liveCluster(t, cli, cluster).ResourceVersion; after != before {
		t.Errorf("status written again: resourceVersion %s -> %s", before, after)
	}
}

// The API server drops fields that the CRD does not list. kubectl refuses them by
// default; other clients may lose the setting without an error.
func TestCrdsListEveryField(t *testing.T) {
	for path, kind := range map[string]struct{ spec, status any }{
		"../../config/crd/kvcacheclusters.kvcache.io.yaml": {
			kvcachev1alpha1.KVCacheClusterSpec{}, kvcachev1alpha1.KVCacheClusterStatus{}},
		"../../config/crd/kvcachetenants.kvcache.io.yaml": {
			kvcachev1alpha1.KVCacheTenantSpec{}, kvcachev1alpha1.KVCacheTenantStatus{}},
	} {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		type schema struct {
			Properties map[string]*schema `json:"properties"`
			Items      *schema            `json:"items"`
			Preserve   bool               `json:"x-kubernetes-preserve-unknown-fields"`
		}
		var crd struct {
			Spec struct {
				Versions []struct {
					Schema struct {
						OpenAPIV3Schema schema `json:"openAPIV3Schema"`
					} `json:"schema"`
				} `json:"versions"`
			} `json:"spec"`
		}
		if err := yaml.Unmarshal(raw, &crd); err != nil {
			t.Fatalf("%s: %v", path, err)
		}
		var check func(at string, typ reflect.Type, s *schema)
		check = func(at string, typ reflect.Type, s *schema) {
			if s == nil {
				t.Errorf("%s: %s is not in the CRD", path, at)
				return
			}
			if typ.Kind() == reflect.Pointer {
				typ = typ.Elem()
			}
			if typ.Kind() == reflect.Slice && !s.Preserve {
				check(at+"[]", typ.Elem(), s.Items)
				return
			}
			if typ.Kind() != reflect.Struct || typ == reflect.TypeOf(metav1.Time{}) || s.Preserve {
				return
			}
			for i := 0; i < typ.NumField(); i++ {
				name, _, _ := strings.Cut(typ.Field(i).Tag.Get("json"), ",")
				if name == "" { // embedded: its fields are fields of this one
					check(at, typ.Field(i).Type, s)
					continue
				}
				check(at+"."+name, typ.Field(i).Type, s.Properties[name])
			}
		}
		root := crd.Spec.Versions[0].Schema.OpenAPIV3Schema
		check("spec", reflect.TypeOf(kind.spec), root.Properties["spec"])
		check("status", reflect.TypeOf(kind.status), root.Properties["status"])
	}
}

func TestTenantApprovalsAreDeepCopied(t *testing.T) {
	in := kvcachev1alpha1.KVCacheClusterSpec{
		TenantData:       &kvcachev1alpha1.TenantDataSpec{Approvals: []kvcachev1alpha1.TenantDataApproval{{DataName: "a"}}},
		TenantIdentities: []kvcachev1alpha1.TenantIdentityApproval{{TenantUID: "a"}},
		ExpectedCalls: []kvcachev1alpha1.ExpectedCall{{API: "kv", SpiffeIDs: []string{"a"},
			Accepted: &kvcachev1alpha1.AcceptedResult{Result: "a"}}},
		ExpectedCallsRound: &kvcachev1alpha1.ExpectedCallsRound{Reason: "a"},
	}
	out := in.DeepCopy()
	if !reflect.DeepEqual(&in, out) {
		t.Errorf("%+v", out)
	}
	out.TenantData.Approvals[0].DataName, out.TenantIdentities[0].TenantUID = "b", "b"
	call := &out.ExpectedCalls[0]
	call.API, call.SpiffeIDs[0], call.Accepted.Result = "b", "b", "b"
	out.ExpectedCallsRound.Reason = "b"
	if in.TenantData.Approvals[0].DataName != "a" || in.TenantIdentities[0].TenantUID != "a" ||
		in.ExpectedCalls[0].API != "kv" || in.ExpectedCalls[0].SpiffeIDs[0] != "a" || in.ExpectedCalls[0].Accepted.Result != "a" ||
		in.ExpectedCallsRound.Reason != "a" {
		t.Error("the copy shares memory with the original")
	}
}

func TestAgentStateSpecIsDeepCopied(t *testing.T) {
	on, class := true, "fast"
	volumes := []kvcachev1alpha1.AgentStateVolume{{ClaimUID: "a"}}
	in := kvcachev1alpha1.KVCacheClusterSpec{
		AgentState: &kvcachev1alpha1.AgentStateSpec{Enabled: &on, StorageClassName: &class,
			Takeover: &kvcachev1alpha1.AgentStateTakeover{Volumes: volumes}},
	}
	out := in.DeepCopy()
	*out.AgentState.Enabled, *out.AgentState.StorageClassName = false, "slow"
	out.AgentState.Takeover.Volumes[0].ClaimUID = "b"
	if !on || class != "fast" || volumes[0].ClaimUID != "a" {
		t.Error("the copy shares memory with the original")
	}
}
