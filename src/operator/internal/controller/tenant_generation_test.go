// The conditions of a KVCacheTenant say which version of its spec they are about.
package controller

import (
	"context"
	"errors"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// recordingPublisher keeps the last published quota. `during` runs while a
// publish is under way.
type recordingPublisher struct {
	qps    uint32
	err    error
	during func()
}

func (p *recordingPublisher) Publish(_ context.Context,
	_ *kvcachev1alpha1.KVCacheCluster, tenant *kvcachev1alpha1.KVCacheTenant) error {
	if p.during != nil {
		p.during()
	}
	if p.err != nil {
		return p.err
	}
	p.qps = tenant.Spec.Quota.QPS
	return nil
}

func TestTenantConditionsNameTheirGeneration(t *testing.T) {
	cluster, tenant := sampleCluster(), sampleTenant("acme", sampleCluster().Name)
	tenant.Generation = 1
	tenant.Spec.Quota.QPS = 1
	r, cli := newTenantReconciler(t, cluster, tenant)
	pub := &recordingPublisher{}
	r.Publisher = pub

	live := func() *kvcachev1alpha1.KVCacheTenant {
		t.Helper()
		var got kvcachev1alpha1.KVCacheTenant
		if err := cli.Get(context.Background(), client.ObjectKeyFromObject(tenant), &got); err != nil {
			t.Fatal(err)
		}
		return &got
	}
	// The API server counts the generation; the fake client leaves it to the test.
	edit := func(change func(*kvcachev1alpha1.KVCacheTenantSpec)) {
		t.Helper()
		got := live()
		got.Generation++
		change(&got.Spec)
		if err := cli.Update(context.Background(), got); err != nil {
			t.Fatal(err)
		}
	}
	expect := func(when, typ string, status metav1.ConditionStatus, generation int64) {
		t.Helper()
		c := getCondition(t, cli, tenant.Name, tenant.Namespace, typ)
		if c == nil || c.Status != status || c.ObservedGeneration != generation {
			t.Errorf("%s: want %s=%s of generation %d, got %+v", when, typ, status, generation, c)
		}
	}
	all := []string{validatedConditionType, publishedConditionType}

	reconcileTenant(t, r, tenant)
	for _, typ := range all {
		expect("first spec", typ, metav1.ConditionTrue, 1)
	}

	// So that a new transition time would be seen.
	aged := live()
	for i := range aged.Status.Conditions {
		aged.Status.Conditions[i].LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	}
	if err := cli.Status().Update(context.Background(), aged); err != nil {
		t.Fatal(err)
	}

	// The conditions read the same: only the generation tells the two apart.
	edit(func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.Quota.QPS = 2 })
	before := getCondition(t, cli, tenant.Name, tenant.Namespace, publishedConditionType)
	pub.during = func() {
		expect("while it is published", publishedConditionType, metav1.ConditionTrue, 1)
	}
	reconcileTenant(t, r, tenant)
	pub.during = nil
	for _, typ := range all {
		expect("second spec", typ, metav1.ConditionTrue, 2)
	}
	if pub.qps != 2 {
		t.Errorf("published %d", pub.qps)
	}
	after := getCondition(t, cli, tenant.Name, tenant.Namespace, publishedConditionType)
	if !after.LastTransitionTime.Equal(&before.LastTransitionTime) {
		t.Errorf("the status did not change, but its transition time did")
	}

	// Nothing new: no write.
	version := live().ResourceVersion
	reconcileTenant(t, r, tenant)
	if got := live().ResourceVersion; got != version {
		t.Errorf("status written again: resourceVersion %s -> %s", version, got)
	}

	edit(func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.Quota.QPS = 3 })
	pub.err = errors.New("etcd is away")
	reconcileTenant(t, r, tenant)
	expect("etcd is away", publishedConditionType, metav1.ConditionFalse, 3)
	pub.err = nil
	reconcileTenant(t, r, tenant)
	expect("etcd is back", publishedConditionType, metav1.ConditionTrue, 3)
	if pub.qps != 3 {
		t.Errorf("published %d", pub.qps)
	}

	// A spec that is refused is not published: what is in etcd is still generation 3.
	edit(func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.TenantID = "no" })
	reconcileTenant(t, r, tenant)
	expect("refused", validatedConditionType, metav1.ConditionFalse, 4)
	expect("refused", publishedConditionType, metav1.ConditionTrue, 3)
}
