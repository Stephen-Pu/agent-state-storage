// The conditions of a KVCacheTenant say which version of its spec they are about.
package controller

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// recordingIdentities keeps the last published names. `during` runs while a
// publish is under way.
type recordingIdentities struct {
	names  []string
	err    error
	during func()
}

func (p *recordingIdentities) PublishIdentities(_ context.Context,
	_ *kvcachev1alpha1.KVCacheCluster, tenant *kvcachev1alpha1.KVCacheTenant) error {
	if p.during != nil {
		p.during()
	}
	if p.err != nil {
		return p.err
	}
	p.names = nil
	for _, id := range tenant.Spec.AllowedIdentities {
		p.names = append(p.names, id.CN)
	}
	return nil
}

func TestTenantConditionsNameTheirGeneration(t *testing.T) {
	cluster, tenant := sampleCluster(), sampleTenant("acme", sampleCluster().Name)
	tenant.Generation = 1
	tenant.Spec.AllowedIdentities = []kvcachev1alpha1.TenantIdentity{{CN: "a"}}
	r, cli := newTenantReconciler(t, cluster, tenant)
	ids := &recordingIdentities{}
	r.Publisher, r.IdentityPublisher = &fakeTenantPublisher{}, ids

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
	all := []string{validatedConditionType, publishedConditionType, identitiesPublishedConditionType}

	reconcileTenant(t, r, tenant)
	for _, typ := range all {
		expect("first list", typ, metav1.ConditionTrue, 1)
	}

	// So that a new transition time would be seen.
	aged := live()
	for i := range aged.Status.Conditions {
		aged.Status.Conditions[i].LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	}
	if err := cli.Status().Update(context.Background(), aged); err != nil {
		t.Fatal(err)
	}

	// Another list of the same length: only the generation tells the two apart.
	edit(func(s *kvcachev1alpha1.KVCacheTenantSpec) {
		s.AllowedIdentities = []kvcachev1alpha1.TenantIdentity{{CN: "b"}}
	})
	before := getCondition(t, cli, tenant.Name, tenant.Namespace, identitiesPublishedConditionType)
	ids.during = func() {
		expect("while it is published", identitiesPublishedConditionType, metav1.ConditionTrue, 1)
	}
	reconcileTenant(t, r, tenant)
	ids.during = nil
	for _, typ := range all {
		expect("second list", typ, metav1.ConditionTrue, 2)
	}
	if want := []string{"b"}; !reflect.DeepEqual(ids.names, want) {
		t.Errorf("published %v, want %v", ids.names, want)
	}
	after := getCondition(t, cli, tenant.Name, tenant.Namespace, identitiesPublishedConditionType)
	if !after.LastTransitionTime.Equal(&before.LastTransitionTime) {
		t.Errorf("the status did not change, but its transition time did")
	}

	// Nothing new: no write.
	version := live().ResourceVersion
	reconcileTenant(t, r, tenant)
	if got := live().ResourceVersion; got != version {
		t.Errorf("status written again: resourceVersion %s -> %s", version, got)
	}

	edit(func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	ids.err = errors.New("etcd is away")
	reconcileTenant(t, r, tenant)
	expect("etcd is away", identitiesPublishedConditionType, metav1.ConditionFalse, 3)
	ids.err = nil
	reconcileTenant(t, r, tenant)
	expect("empty list", identitiesPublishedConditionType, metav1.ConditionTrue, 3)
	if len(ids.names) != 0 {
		t.Errorf("published %v, want nothing", ids.names)
	}

	// A spec that is refused is not published: what is in etcd is still generation 3.
	edit(func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.TenantID = "no" })
	reconcileTenant(t, r, tenant)
	expect("refused", validatedConditionType, metav1.ConditionFalse, 4)
	expect("refused", identitiesPublishedConditionType, metav1.ConditionTrue, 3)
}
