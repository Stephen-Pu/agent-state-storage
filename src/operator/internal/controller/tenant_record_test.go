package controller

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

const yes = "uid-demo/record-1"

func recordOf(t *testing.T, cli client.Client) *corev1.ConfigMap {
	t.Helper()
	var cm corev1.ConfigMap
	if err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: "demo-tenants"}, &cm); err != nil {
		t.Fatal(err)
	}
	return &cm
}

func takeover(s *kvcachev1alpha1.KVCacheClusterSpec) {
	s.AgentState = &kvcachev1alpha1.AgentStateSpec{Takeover: &kvcachev1alpha1.AgentStateTakeover{ClusterUID: "uid-demo"}}
}

func TestOnlyAClusterWithNothingInItStartsWithTheList(t *testing.T) {
	record := func(data map[string]string) *corev1.ConfigMap {
		cm := &corev1.ConfigMap{ObjectMeta: childObjectMeta(onlyListedCluster(), "tenants"), Data: data}
		cm.UID = "record-1"
		return cm
	}
	volume := func(name string) client.Object {
		return &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "kvcache"}}
	}
	strict := DesiredStatefulSet(onlyListedCluster(), true, true)
	setOnlyListed(strict)
	list := `{"schema_version":2,"namespace":"kvcache","version":1,"tenants":[]}`
	for name, x := range map[string]struct {
		there  []client.Object
		change func(*kvcachev1alpha1.KVCacheClusterSpec)
		want   string
	}{
		"new":                         {want: yes},
		"the record is there already": {there: []client.Object{record(nil)}, want: yes},
		"volumes of others":           {there: []client.Object{volume("agent-state-demo-2-nodes-0"), volume("data-demo-etcd-0")}, want: yes},
		"the other mode":              {change: func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil }, want: "no"},
		"volumes to take over":        {change: takeover, want: "no"},
		"it has nodes":                {there: []client.Object{strict}, want: "no"},
		"it has a volume":             {there: []client.Object{volume("agent-state-demo-nodes-7")}, want: "no"},
		"the record has a list":       {there: []client.Object{record(map[string]string{tenantListKey: list})}, want: "no"},
		"it was settled":              {there: []client.Object{record(map[string]string{fromStartKey: "no"})}, want: "no"},
		"it was settled, with nodes":  {there: []client.Object{strict, record(map[string]string{fromStartKey: yes})}, want: yes},
	} {
		c := onlyListedCluster()
		if x.change != nil {
			x.change(&c.Spec)
		}
		_, cli := newReconciler(t, append(x.there, c)...)
		cli = withUIDs(cli)
		for range 2 {
			got, err := ensureTenantRecord(context.Background(), cli, cli, c)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if kept := recordOf(t, cli); got.Data[fromStartKey] != x.want || kept.Data[fromStartKey] != x.want || kept.Annotations[aboutAnnotation] == "" && x.there == nil {
				t.Errorf("%s: %q, the record is %+v; want %q", name, got.Data[fromStartKey], kept, x.want)
			}
		}
		if isFromStart(recordOf(t, cli), c) != (x.want == yes) {
			t.Errorf("%s: it counts: %v", name, x.want != yes)
		}
	}

	// It says nothing about another record, or another cluster of that name.
	c, backup, later := onlyListedCluster(), record(map[string]string{fromStartKey: yes}), onlyListedCluster()
	backup.UID, later.UID = "record-2", "uid-later"
	if isFromStart(backup, c) || isFromStart(record(map[string]string{fromStartKey: yes}), later) || isFromStart(&corev1.ConfigMap{Data: map[string]string{fromStartKey: "uid-demo/"}}, c) {
		t.Error("it counts for others")
	}
}

func TestTheIDOfATenantNeedsNoApprovalFromTheStart(t *testing.T) {
	A, B := wants("A", "1", ""), wants("B", "2", "1")
	fromStart := tenantRules{record: "R", fromStart: true}
	one, _ := nextTenantList(tenantList{}, []tenantClaim{A}, fromStart)
	gone, _ := nextTenantList(one, nil, fromStart)
	for name, x := range map[string]struct {
		prev   tenantList
		claims []tenantClaim
		rules  tenantRules
		want   string
		reason string // of the last one
	}{
		"its own ID":                  {claims: []tenantClaim{A}, rules: fromStart, want: "1=1?[]"},
		"its own ID, written out":     {claims: []tenantClaim{wants("A", "1", "1")}, rules: fromStart, want: "1=1?[]"},
		"not from the start":          {claims: []tenantClaim{A}, rules: tenantRules{record: "R"}, want: "", reason: "NeedsApproval"},
		"another name":                {claims: []tenantClaim{wants("A", "1", "acme")}, rules: fromStart, want: "", reason: "NeedsApproval"},
		"the ID of another one":       {claims: []tenantClaim{A, B}, rules: fromStart, want: "1=1?[]", reason: "NeedsApproval"},
		"an ID that two have":         {claims: []tenantClaim{A, wants("C", "1", "")}, rules: fromStart, want: "", reason: "DataTaken"},
		"the ID of a deleted one":     {prev: gone, claims: []tenantClaim{wants("C", "1", "")}, rules: fromStart, want: "| 1?<A/2", reason: "NeedsApproval"},
		"identities need an approval": {claims: []tenantClaim{wants("A", "1", "", "x")}, rules: fromStart, want: "1=1?[]"},
	} {
		list, outcomes := nextTenantList(x.prev, x.claims, x.rules)
		if got := show(list); got != x.want {
			t.Errorf("%s: %q, want %q", name, got, x.want)
		}
		last := outcomes[x.claims[len(x.claims)-1].tenant.UID]
		if last.reason != x.reason {
			t.Errorf("%s: %+v, want %q", name, last, x.reason)
		}
	}
}

// Who has a name because it was free keeps it. But when others may have stored something
// under it, it counts as not approved until somebody has approved it.
func TestANameThatWasFreeNeedsAnApprovalLater(t *testing.T) {
	A, moved := wants("A", "1", ""), wants("A", "1", "acme")
	start, later := approving("acme:A"), approving("acme:A")
	start.fromStart = true
	type step struct {
		claim  tenantClaim
		rules  tenantRules
		want   string
		reason string
	}
	for name, steps := range map[string][]step{
		"it keeps it": {
			{A, start, "1=1?[] v1", ""},
			{A, later, "1=1?[] v1", "NeedsApproval"},
			{A, approving("1:A"), "1=1[] v2", ""},
			{A, later, "1=1[] v2", ""}, // an approval counts once
		},
		"approved while the cluster is new": {
			{A, start, "1=1?[] v1", ""},
			{A, func() tenantRules { r := approving("1:A"); r.fromStart = true; return r }(), "1=1[] v2", ""},
		},
		"it was away meanwhile": {
			{A, start, "1=1?[] v1", ""},
			{moved, start, "1=acme[] | 1?<A/2 v2", ""},
			{wants("A", "1", "1"), later, "1=acme[] | 1?<A/2 v2", "NeedsApproval"},
			{wants("A", "1", "1"), approving("1:A<A/2"), "1=1[] | acme<A/3 v3", ""},
		},
		"it comes back while the cluster is new": {
			{A, start, "1=1?[] v1", ""},
			{moved, start, "1=acme[] | 1?<A/2 v2", ""},
			{wants("A", "1", "1"), start, "1=1?[] | acme<A/3 v3", ""},
			{A, later, "1=1?[] | acme<A/3 v3", "NeedsApproval"},
		},
	} {
		var list tenantList
		for i, x := range steps {
			var outcomes map[types.UID]tenantOutcome
			list, outcomes = nextTenantList(list, []tenantClaim{x.claim}, x.rules)
			if got := fmt.Sprintf("%s v%d", show(list), list.Version); got != x.want || outcomes["A"].reason != x.reason {
				t.Errorf("%s, step %d: %s, %+v; want %s, %q", name, i, got, outcomes["A"], x.want, x.reason)
			}
		}
	}
}

// A volume of another cluster can have the sessions of somebody else under the name of a
// tenant of this one. Each volume needs its own look at that, also later ones.
func TestAVolumeOfAnotherClusterIsComparedWithTheTenants(t *testing.T) {
	c := onlyListedCluster()
	r, cli := newReconciler(t, c)
	cli = withUIDs(cli)
	r.Client = cli
	reconcileOnce(t, r, c)
	setList := func(body string) {
		record := recordOf(t, cli)
		record.Data[tenantListKey] = body
		if err := cli.Update(context.Background(), record); err != nil {
			t.Fatal(err)
		}
	}
	claim := func(i int) *corev1.PersistentVolumeClaim {
		pvc := &corev1.PersistentVolumeClaim{}
		err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: fmt.Sprint("agent-state-demo-nodes-", i)}, pvc)
		if err != nil {
			t.Fatal(err)
		}
		return pvc
	}
	for i := range [4]int{} {
		owner := "uid-other"
		if i < 2 {
			owner = "uid-demo"
		}
		if err := cli.Create(context.Background(), &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{
			Name: fmt.Sprint("agent-state-demo-nodes-", i), Namespace: "kvcache", UID: types.UID(fmt.Sprint("claim-", i)),
			Annotations: map[string]string{clusterUIDAnnotation: owner}}}); err != nil {
			t.Fatal(err)
		}
	}
	id := string(recordOf(t, cli).UID)
	const empty = `{"schema_version":2,"namespace":"kvcache","version":1,"tenants":[],"retired":[]}`
	list := func(version int) string {
		return fmt.Sprintf(`{"schema_version":2,"namespace":"kvcache","version":%d,"tenants":[{"tenant":"1","data":"1","uid":"uid-a","name":"a","identities":[]}],"retired":[]}`, version)
	}
	with := func(record string, version int64) *kvcachev1alpha1.TenantListVersion {
		return &kvcachev1alpha1.TenantListVersion{RecordID: record, ListVersion: version}
	}
	for _, x := range []struct {
		when     string
		list     string
		replicas int32
		third    *kvcachev1alpha1.TenantListVersion // what the entries of the two volumes say
		fourth   *kvcachev1alpha1.TenantListVersion
		want     int32
		message  string
	}{
		{"there is no list", "", 3, nil, nil, 2, "demo-tenants does not have the list"},
		{"nobody has looked", list(4), 3, nil, nil, 2, "comparedWith: {recordID: " + id + ", listVersion: 4}"},
		{"again", list(4), 3, nil, nil, 2, "what is on agent-state-demo-nodes-2 under"},
		{"an earlier list", list(5), 3, with(id, 4), nil, 2, "listVersion: 5"},
		{"another record", list(5), 3, with("record-0", 5), nil, 2, "listVersion: 5"},
		{"somebody has", list(5), 3, with(id, 5), nil, 3, ""},
		{"the next volume", list(5), 4, with(id, 5), nil, 3, "what is on agent-state-demo-nodes-3 under"},
		{"the first one is ours", list(6), 4, with(id, 5), with(id, 6), 4, ""},
		{"it stays", list(7), 4, with(id, 5), with(id, 6), 4, ""},
	} {
		setList(x.list)
		change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			s.NodeReplicas = x.replicas
			s.AgentState = &kvcachev1alpha1.AgentStateSpec{Takeover: &kvcachev1alpha1.AgentStateTakeover{ClusterUID: "uid-demo",
				Volumes: []kvcachev1alpha1.AgentStateVolume{{ClaimUID: "claim-2", FromClusterUID: "uid-other", ComparedWith: x.third},
					{ClaimUID: "claim-3", FromClusterUID: "uid-other", ComparedWith: x.fourth}}}}
		})
		reconcileOnce(t, r, c)
		var now kvcachev1alpha1.KVCacheCluster
		if err := cli.Get(context.Background(), client.ObjectKeyFromObject(c), &now); err != nil {
			t.Fatal(err)
		}
		owned := meta.FindStatusCondition(now.Status.Conditions, conditionVolumesOwned)
		var ours int32
		for i := range [4]int{} {
			if claim(i).Annotations[clusterUIDAnnotation] == "uid-demo" {
				ours++
			}
		}
		reconcileOnce(t, r, c) // a node has the volume now, so nothing is left to compare
		for i := range [4]int{} {
			if v, ok := claim(i).Annotations["kvcache.io/compared-with"]; ok {
				t.Errorf("%s: %s still says %q", x.when, claim(i).Name, v)
			}
		}
		if got := *nodesOf(t, cli).Spec.Replicas; got != x.want || ours != x.want || (owned.Reason == "TenantsNotCompared") != (x.message != "") ||
			!strings.Contains(owned.Message, x.message) {
			t.Errorf("%s: %d nodes, %d volumes, %s: %s", x.when, got, ours, owned.Reason, owned.Message)
		}
		if got := recordOf(t, cli).Data[fromStartKey]; got != "no" {
			t.Errorf("%s: the record says %q", x.when, got)
		}
	}
	anybody := c.DeepCopy()
	anybody.Spec.TenantAccess = nil
	for _, x := range []struct {
		when, list string
		cluster    *kvcachev1alpha1.KVCacheCluster
		want       string
	}{
		{"no tenants", empty, c, ""},
		{"no list where anybody gets in", "", anybody, ""},
		{"tenants where anybody gets in", list(8), anybody, "listVersion: 8"},
		{"a broken list where anybody gets in", "{", anybody, "cannot be read"},
	} {
		setList(x.list)
		_, _, why, err := r.notCompared(context.Background(), x.cluster, nil, recordOf(t, cli), map[string]*kvcachev1alpha1.TenantListVersion{"x": nil})
		if err != nil || (why == "") != (x.want == "") || !strings.Contains(why, x.want) {
			t.Errorf("%s: %q, %v; want %q", x.when, why, err, x.want)
		}
	}
}

// Somebody approved that a gets "acme" before a volume came where "acme" is of somebody
// else, and whoever took the volume over saw a list without "acme". Both were right.
func TestAnApprovalAndATakeoverDoNotMeet(t *testing.T) {
	const theirs = "acme"
	type hooks struct {
		beforeRecord func(*corev1.ConfigMap) // before the record is written
		beforeClaim  func()                  // before the claim is written
		claimErr     error                   // for that
	}
	start := func(t *testing.T) (*KVCacheClusterReconciler, *listTest, *hooks) {
		r, l := newClusterTest(t, listedAs("a", "1", ""), listedAs("b", "2", ""))
		h := &hooks{}
		cli := interceptor.NewClient(l.cli.(client.WithWatch), interceptor.Funcs{
			Update: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
				if cm, ok := o.(*corev1.ConfigMap); ok && cm.Name == "demo-tenants" && h.beforeRecord != nil {
					f := h.beforeRecord
					h.beforeRecord = nil // what it does itself is not held up
					f(cm)
				}
				if _, ok := o.(*corev1.PersistentVolumeClaim); ok {
					if f := h.beforeClaim; f != nil {
						h.beforeClaim = nil
						f()
					}
					if h.claimErr != nil {
						return h.claimErr
					}
				}
				return w.Update(ctx, o, opts...)
			}})
		r.Client, l.cli, l.r.Client = cli, cli, cli
		both(t, r, l)
		if err := cli.Create(context.Background(), claim(2, "uid-other")); err != nil {
			t.Fatal(err)
		}
		return r, l, h
	}
	ask := func(l *listTest) { l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = theirs }) }
	take := func(l *listTest) { // with the list of now
		record := recordOf(l.T, l.cli)
		l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			s.NodeReplicas = 3
			s.AgentState = &kvcachev1alpha1.AgentStateSpec{Takeover: &kvcachev1alpha1.AgentStateTakeover{ClusterUID: "uid-demo",
				Volumes: []kvcachev1alpha1.AgentStateVolume{{ClaimUID: "claim-2", FromClusterUID: "uid-other",
					ComparedWith: &kvcachev1alpha1.TenantListVersion{RecordID: string(record.UID), ListVersion: listOf(record.Data[tenantListKey]).Version}}}}}
		})
	}
	try := func(r *KVCacheClusterReconciler, l *listTest) error {
		_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(l.cluster)})
		return err
	}
	state := func(l *listTest) string {
		has := "own data"
		for _, x := range listOf(recordOf(l.T, l.cli).Data[tenantListKey]).Tenants {
			if x.Data == theirs {
				has = "acme"
			}
		}
		return fmt.Sprintf("%d nodes, volume of %s, a has %s", *nodesOf(l.T, l.cli).Spec.Replicas, ownerOf(l.T, l.cli, 2), has)
	}
	const taken, given = "3 nodes, volume of uid-demo, a has own data", "2 nodes, volume of uid-other, a has acme"
	expect := func(t *testing.T, l *listTest, when, want string) {
		t.Helper()
		if got := state(l); got != want {
			t.Fatalf("%s: %s; want %s", when, got, want)
		}
	}
	approve := func(l *listTest, volumes int64) {
		a := approval(theirs, "uid-a", "", string(recordOf(l.T, l.cli).UID))
		a.VolumesVersion = volumes
		l.approve(a)
	}

	t.Run("approved long before it is asked for", func(t *testing.T) {
		r, l, _ := start(t)
		approve(l, 0)
		both(t, r, l)
		take(l)
		both(t, r, l)
		expect(t, l, "taken over", taken)
		ask(l)
		both(t, r, l)
		expect(t, l, "asked for", taken)
		l.expect("asked for", "a", "DataBound", "False", 2, "volumesVersion: 1}")
		approve(l, 1)
		both(t, r, l)
		expect(t, l, "approved again", "3 nodes, volume of uid-demo, a has acme")
	})
	t.Run("the list is first", func(t *testing.T) {
		r, l, h := start(t)
		// The check has passed when this runs: the next write is that of the takeover.
		both(t, r, l)
		if err := l.cli.Update(context.Background(), func() client.Object {
			record := recordOf(t, l.cli)
			record.Data[fromStartKey] = "no"
			return record
		}()); err != nil {
			t.Fatal(err)
		}
		approve(l, 0)
		take(l)
		ask(l)
		h.beforeRecord = func(cm *corev1.ConfigMap) {
			if cm.Data["volumesVersion"] != "1" {
				t.Errorf("the first write is %+v", cm.Data)
			}
			if _, err := l.reconcile(); err != nil {
				t.Error(err)
			}
		}
		if err := try(r, l); err == nil {
			t.Error("the record was written although the list had changed")
		}
		expect(t, l, "interrupted", given)
		both(t, r, l)
		expect(t, l, "again", given)
		if c := l.condition(conditionVolumesOwned); c.Reason != "TenantsNotCompared" {
			t.Errorf("%s: %s", c.Reason, c.Message)
		}
	})
	t.Run("the takeover is first", func(t *testing.T) {
		r, l, h := start(t)
		approve(l, 0)
		take(l)
		ask(l)
		h.beforeRecord = func(cm *corev1.ConfigMap) { // the list with "acme" is worked out
			if !strings.Contains(cm.Data[tenantListKey], theirs) {
				t.Errorf("the first write is %+v", cm.Data)
			}
			if err := try(r, l); err != nil {
				t.Error(err)
			}
		}
		if _, err := l.reconcile(); err == nil {
			t.Error("the list was written although there was a takeover")
		}
		expect(t, l, "interrupted", taken)
		both(t, r, l)
		expect(t, l, "again", taken)
		l.expect("again", "a", "DataBound", "False", 2, "volumesVersion: 1}")
	})
	t.Run("interrupted before the claim is ours", func(t *testing.T) {
		r, l, h := start(t)
		approve(l, 0)
		take(l)
		h.claimErr = errors.New("operator interrupted")
		if err := try(r, l); err == nil {
			t.Fatal("the failure was swallowed")
		}
		h.claimErr = nil
		ask(l)
		if _, err := l.reconcile(); err != nil {
			t.Fatal(err)
		}
		expect(t, l, "interrupted", "2 nodes, volume of uid-other, a has own data")
		both(t, r, l)
		expect(t, l, "again", taken)
		l.expect("again", "a", "DataBound", "False", 2, "volumesVersion: 2}")
		if got := recordOf(t, l.cli).Data["volumesTakenOver"]; got != "agent-state-demo-nodes-2 claim-2\n" {
			t.Errorf("the record has the volumes %q", got)
		}
	})
	// Whoever approves something with the new number has to know which volume it is about,
	// also when the claim does not say yet that it is ours.
	t.Run("approved between the number and the claim", func(t *testing.T) {
		r, l, h := start(t)
		take(l)
		ask(l)
		seen := false
		h.beforeClaim = func() {
			seen = true
			if _, err := l.reconcile(); err != nil {
				t.Error(err)
			}
			expect(t, l, "in between", "2 nodes, volume of uid-other, a has own data")
			l.expect("in between", "a", "DataBound", "False", 2, "volumesVersion: 1}")
			l.expect("in between", "a", "DataBound", "False", 2, "volumes of another cluster: agent-state-demo-nodes-2.")
		}
		if err := try(r, l); err != nil || !seen {
			t.Fatal(err, seen)
		}
		expect(t, l, "taken over", taken)

		// The next two are there as well, and the first one is not forgotten.
		for i := 3; i < 5; i++ {
			if err := l.cli.Create(context.Background(), claim(i, "uid-other")); err != nil {
				t.Fatal(err)
			}
		}
		take(l)
		l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			third := s.AgentState.Takeover.Volumes[0]
			fourth := third
			third.ClaimUID, fourth.ClaimUID = "claim-3", "claim-4"
			s.NodeReplicas, s.AgentState.Takeover.Volumes = 5, []kvcachev1alpha1.AgentStateVolume{third, fourth}
		})
		both(t, r, l)
		l.expect("the next two", "a", "DataBound", "False", 2,
			"volumes of another cluster: agent-state-demo-nodes-2, agent-state-demo-nodes-3, agent-state-demo-nodes-4.")
	})
	t.Run("a tenant comes back to its name", func(t *testing.T) {
		r, l, _ := start(t)
		approve(l, 0)
		ask(l)
		both(t, r, l)
		l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = id1 }) // back, as it was never away
		both(t, r, l)
		take(l)
		both(t, r, l)
		expect(t, l, "taken over", taken)
		ask(l)
		both(t, r, l)
		expect(t, l, "back", taken)
		l.expect("back", "a", "DataBound", "False", 4, "fromTenantUID: uid-a, freeSince: 3")
	})
}

// The claim has the UID of this cluster, but no node uses it yet, and the operator stops
// there. What was compared does not count any more if the list changes meanwhile.
func TestAnInterruptedTakeoverIsComparedAgain(t *testing.T) {
	const none = `{"schema_version":2,"namespace":"kvcache","version":7,"tenants":[],"retired":[]}`
	list := func(version int) string {
		return fmt.Sprintf(`{"schema_version":2,"namespace":"kvcache","version":%d,"tenants":[{"tenant":"1","data":"1","uid":"uid-a","name":"a","identities":[]}],"retired":[]}`, version)
	}
	type entry struct {
		none    bool // there is no entry
		version int64
	}
	for name, x := range map[string]struct {
		before string
		at     entry
		after  string
		then   entry
		asks   bool
	}{
		"nothing has changed":                       {list(7), entry{version: 7}, list(7), entry{version: 7}, false},
		"nothing has changed, the entry is gone":    {list(7), entry{version: 7}, list(7), entry{none: true}, false},
		"the list has changed":                      {list(7), entry{version: 7}, list(8), entry{version: 7}, true},
		"the list has changed, the entry is gone":   {list(7), entry{version: 7}, list(8), entry{none: true}, true},
		"it is the first tenant":                    {none, entry{}, list(8), entry{}, true},
		"there are still no tenants":                {none, entry{}, none, entry{}, false},
		"it is the first tenant, no entry":          {none, entry{}, list(8), entry{none: true}, true},
		"somebody has compared it again in between": {list(7), entry{version: 7}, list(8), entry{version: 8}, false},
	} {
		t.Run(name, func(t *testing.T) {
			c := onlyListedCluster()
			r, cli := newReconciler(t, c)
			stop := false
			cli = interceptor.NewClient(withUIDs(cli).(client.WithWatch), interceptor.Funcs{
				Update: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
					if _, ok := o.(*appsv1.StatefulSet); ok && stop {
						return errors.New("operator interrupted")
					}
					return w.Update(ctx, o, opts...)
				}})
			r.Client = cli
			reconcileOnce(t, r, c)
			if err := cli.Create(context.Background(), claim(2, "uid-other")); err != nil {
				t.Fatal(err)
			}
			id := string(recordOf(t, cli).UID)
			set := func(body string, replicas int32, e entry) {
				t.Helper()
				record := recordOf(t, cli)
				record.Data[tenantListKey] = body
				if err := cli.Update(context.Background(), record); err != nil {
					t.Fatal(err)
				}
				volume := kvcachev1alpha1.AgentStateVolume{ClaimUID: "claim-2", FromClusterUID: "uid-other"}
				if e.version > 0 {
					volume.ComparedWith = &kvcachev1alpha1.TenantListVersion{RecordID: id, ListVersion: e.version}
				}
				change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
					s.NodeReplicas, s.AgentState = replicas, nil
					if !e.none {
						s.AgentState = &kvcachev1alpha1.AgentStateSpec{Takeover: &kvcachev1alpha1.AgentStateTakeover{
							ClusterUID: "uid-demo", Volumes: []kvcachev1alpha1.AgentStateVolume{volume}}}
					}
				})
			}
			expect := func(when string, replicas int32, message string) {
				t.Helper()
				var now kvcachev1alpha1.KVCacheCluster
				if err := cli.Get(context.Background(), client.ObjectKeyFromObject(c), &now); err != nil {
					t.Fatal(err)
				}
				owned := meta.FindStatusCondition(now.Status.Conditions, conditionVolumesOwned)
				if got := *nodesOf(t, cli).Spec.Replicas; got != replicas || !strings.Contains(owned.Message, message) {
					t.Fatalf("%s: %d nodes, %s: %s", when, got, owned.Reason, owned.Message)
				}
			}

			set(x.before, 3, x.at)
			stop = true
			if _, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)}); err == nil {
				t.Fatal("the failure was swallowed")
			}
			stop = false
			if got := *nodesOf(t, cli).Spec.Replicas; got != 2 || ownerOf(t, cli, 2) != "uid-demo" {
				t.Fatalf("%d nodes, the volume is of %s", got, ownerOf(t, cli, 2))
			}

			set(x.after, 3, x.then)
			reconcileOnce(t, r, c)
			if x.asks {
				expect("again", 2, "comparedWith: {recordID: "+id+", listVersion: 8}")
				reconcileOnce(t, r, c)
				expect("and again", 2, "what is on agent-state-demo-nodes-2 under")
				set(x.after, 3, entry{version: 8})
				reconcileOnce(t, r, c)
			}
			expect("it goes on", 3, "all volumes belong to this cluster")

			// A node has it now. What changes later is for whoever approves that.
			reconcileOnce(t, r, c)
			set(list(9), 2, entry{none: true})
			reconcileOnce(t, r, c)
			set(list(9), 3, entry{none: true})
			reconcileOnce(t, r, c)
			expect("less and more nodes", 3, "all volumes belong to this cluster")
		})
	}
}

// Before a node can take data under any name, the record says so.
func TestTheRecordKnowsBeforeANodeHasTheOldRule(t *testing.T) {
	for name, spec := range map[string]func(*kvcachev1alpha1.KVCacheClusterSpec){
		"the other mode": func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess.Mode = "AnyCertificate" },
		"no mode":        func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil },
	} {
		for _, started := range []bool{false, true} {
			c := onlyListedCluster()
			r, cli := newReconciler(t, c)
			cli = withUIDs(cli)
			var record *corev1.ConfigMap
			r.Client = cli
			if started {
				reconcileOnce(t, r, c)
				if !hasFlag(nodesOf(t, cli)) {
					t.Fatal("no flag")
				}
			} else if _, err := ensureTenantRecord(context.Background(), cli, cli, c); err != nil {
				t.Fatal(err)
			}
			if got := recordOf(t, cli); !isFromStart(got, c) {
				t.Fatalf("it starts with %+v", got)
			}
			look := func(o client.Object) {
				if _, ok := o.(*appsv1.StatefulSet); ok && o.GetName() == "demo-nodes" && record == nil {
					record = recordOf(t, cli)
				}
			}
			r.Client = interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
				Create: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.CreateOption) error {
					look(o)
					return w.Create(ctx, o, opts...)
				},
				Update: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
					look(o)
					return w.Update(ctx, o, opts...)
				},
				Patch: func(ctx context.Context, w client.WithWatch, o client.Object, p client.Patch, opts ...client.PatchOption) error {
					look(o)
					return w.Patch(ctx, o, p, opts...)
				},
			})
			change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) { spec(s); s.Image = "next" })
			reconcileOnce(t, r, c)
			if record == nil || record.Data[fromStartKey] != "no" {
				t.Errorf("%s, with nodes %v: when the nodes changed, the record was %+v", name, started, record)
			}
			// It does not come back.
			change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) { *s = onlyListedCluster().Spec })
			reconcileOnce(t, r, c)
			if got := recordOf(t, cli).Data[fromStartKey]; got != "no" {
				t.Errorf("%s, with nodes %v: %q afterwards", name, started, got)
			}
		}
	}
}

// both runs the two controllers in turn, as they would run beside each other.
func both(t *testing.T, r *KVCacheClusterReconciler, l *listTest) {
	t.Helper()
	for range [3]int{} {
		reconcileOnce(t, r, l.cluster)
		if _, err := l.reconcile(); err != nil {
			t.Fatal(err)
		}
	}
}

func newClusterTest(t *testing.T, tenants ...client.Object) (*KVCacheClusterReconciler, *listTest) {
	t.Helper()
	c := onlyListedCluster()
	r, cli := newReconciler(t, append(tenants, c)...)
	r.Client = withUIDs(cli)
	etcd := &memListEtcd{}
	return r, &listTest{t, &TenantListReconciler{Client: r.Client, Etcd: etcd}, r.Client, etcd, c}
}

// Something is missing without which the nodes of a new cluster do not start. They do not
// start with the old rule either.
func TestANewClusterNeverHasTheOldRule(t *testing.T) {
	r, l := newClusterTest(t)
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantListMaxAgeSeconds = nil })
	both(t, r, l)
	if sts := nodesOf(t, l.cli); sts != nil {
		t.Fatalf("there are nodes, with the flag: %v", hasFlag(sts))
	}
	if c := l.condition("OnlyListedTenants"); c.Reason != "Held" || c.Message != "the nodes are not started without spec.tenantListMaxAgeSeconds" {
		t.Errorf("%s: %s", c.Reason, c.Message)
	}
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantListMaxAgeSeconds = seconds(60) })
	both(t, r, l)
	if !hasFlag(nodesOf(t, l.cli)) || !isFromStart(recordOf(t, l.cli), l.cluster) {
		t.Errorf("nothing is missing: %+v", recordOf(t, l.cli).Data)
	}
}

// Somebody goes back to an earlier version of the StatefulSet, or takes the flag out by
// hand. The nodes get it back at once, but meanwhile they may have let in anybody.
func TestOnlyTheModeBringsTheOldRuleBack(t *testing.T) {
	r, l := newClusterTest(t)
	both(t, r, l)
	if !isFromStart(recordOf(t, l.cli), l.cluster) {
		t.Fatalf("the record is %+v", recordOf(t, l.cli))
	}
	sts := nodesOf(t, l.cli)
	args := &sts.Spec.Template.Spec.Containers[0].Args
	*args = (*args)[:len(*args)-1]
	if err := l.cli.Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	if hasFlag(nodesOf(t, l.cli)) {
		t.Fatal("it is not the last argument")
	}
	both(t, r, l)
	if !hasFlag(nodesOf(t, l.cli)) {
		t.Errorf("the nodes have the old rule: %+v", l.condition("OnlyListedTenants"))
	}
	if got := recordOf(t, l.cli).Data[fromStartKey]; got != "no" {
		t.Errorf("the record says %q", got)
	}
}

// Nodes that change to the list later are marked like those of a new cluster.
func TestTheStatefulSetSaysWhichRuleItHas(t *testing.T) {
	one := int32(1)
	set := func(annotations map[string]string) *appsv1.StatefulSet {
		return &appsv1.StatefulSet{ObjectMeta: metav1.ObjectMeta{Annotations: annotations},
			Spec: appsv1.StatefulSetSpec{Replicas: &one}}
	}
	marked := map[string]string{onlyListedAnnotation: "true"}
	for _, x := range []struct {
		name          string
		live, desired map[string]string
		want          string
		changed       bool
	}{
		{"it gets the list", nil, marked, "true", true},
		{"it has it", map[string]string{onlyListedAnnotation: "true"}, marked, "true", false},
		{"it loses it", map[string]string{onlyListedAnnotation: "true", "x": "y"}, nil, "", true},
		{"it never had it", map[string]string{"x": "y"}, nil, "", false},
	} {
		live := set(x.live)
		changed := mergeStatefulSet(live, set(x.desired))
		if got := live.Annotations[onlyListedAnnotation]; got != x.want || changed != x.changed || live.Annotations["x"] != x.live["x"] {
			t.Errorf("%s: %v, changed: %v", x.name, live.Annotations, changed)
		}
	}
}

// There was a time when everybody could store something under the name of a, and then the
// nodes were deleted.
func TestNodesComeBackWhenTheNamesAreApproved(t *testing.T) {
	r, l := newClusterTest(t, listedAs("a", "1", ""))
	both(t, r, l)
	l.expect("new", "a", "DataBound", "True", 1, "")
	remove := func() {
		if err := l.cli.Delete(context.Background(), nodesOf(t, l.cli)); err != nil {
			t.Fatal(err)
		}
	}
	remove()
	if _, err := l.reconcile(); err != nil { // before there are nodes again
		t.Fatal(err)
	}
	if c := l.condition("OnlyListedTenants"); c.Reason == "Held" {
		t.Errorf("nothing is missing in a new cluster: %s", c.Message)
	}
	both(t, r, l)
	if !hasFlag(nodesOf(t, l.cli)) {
		t.Fatal("the nodes do not come back")
	}
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil })
	both(t, r, l)
	if sts := nodesOf(t, l.cli); sts == nil || hasFlag(sts) || sts.Annotations[onlyListedAnnotation] != "" {
		t.Fatalf("the mode is not gone: %+v", sts)
	}
	remove()
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = onlyListedCluster().Spec.TenantAccess })
	both(t, r, l)
	if sts := nodesOf(t, l.cli); sts != nil {
		t.Fatalf("there are nodes, with the flag: %v", hasFlag(sts))
	}
	if c := l.condition("OnlyListedTenants"); c.Reason != "Held" || c.Message != "the nodes are not started without DataBound of KVCacheTenant a" {
		t.Errorf("%s: %s", c.Reason, c.Message)
	}
	l.approve(approval(id1, "uid-a", "", string(recordOf(t, l.cli).UID)))
	both(t, r, l)
	if !hasFlag(nodesOf(t, l.cli)) {
		t.Errorf("a is approved: %+v", l.condition("OnlyListedTenants"))
	}
}

func TestATenantOfANewClusterGetsItsDataAtOnce(t *testing.T) {
	start := func(t *testing.T) *listTest {
		l := newListTest(t, listedAs("a", "1", ""))
		l.cluster.UID = "uid-demo"
		if err := l.cli.Update(context.Background(), l.cluster); err != nil {
			t.Fatal(err)
		}
		l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			*s = onlyListedCluster().Spec
		})
		return l
	}
	pass := func(l *listTest) {
		l.Helper()
		if _, err := l.reconcile(); err != nil {
			l.Fatal(err)
		}
	}
	t.Run("new", func(t *testing.T) {
		l := start(t)
		pass(l)
		l.holds("new", id1+"="+id1+"?[]", 1)
		l.expect("new", "a", "DataBound", "True", 1, "")
		l.create(listedAs("b", "2", ""))
		pass(l)
		l.holds("later", id1+"="+id1+"?[] "+id2+"="+id2+"?[]", 2) // the record still says it
		if got := l.record().Data[fromStartKey]; got != yes {
			t.Errorf("the record says %q", got)
		}
	})
	t.Run("etcd has a list of before", func(t *testing.T) {
		l := start(t)
		l.etcd.body = `{"schema_version":2,"namespace":"` + l.cluster.Namespace + `","version":4,"tenants":[],"retired":[]}`
		pass(l)
		l.holds("etcd has a list of before", "", 4)
		l.expect("etcd has a list of before", "a", "DataBound", "False", 1, "")
		if got := l.record().Data[fromStartKey]; got != "no" {
			t.Errorf("the record says %q", got)
		}
	})
}
