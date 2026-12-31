package controller

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

func anybodyGetsIn(s *kvcachev1alpha1.KVCacheClusterSpec) {
	s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "AnyCertificate"}
}

func onlyTheListed(s *kvcachev1alpha1.KVCacheClusterSpec) {
	s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
}

// ownedBy makes them the nodes of this cluster. The API server and Kubernetes go by the UID.
func ownedBy(c *kvcachev1alpha1.KVCacheCluster, sts *appsv1.StatefulSet) *appsv1.StatefulSet {
	sts.OwnerReferences = []metav1.OwnerReference{*metav1.NewControllerRef(c, kvcachev1alpha1.GroupVersion.WithKind("KVCacheCluster"))}
	return sts
}

// withSecrets is for a cluster that got its Secrets while something of a deleted one was
// there. An earlier operator did not wait for that.
func withSecrets(t *testing.T, r *KVCacheClusterReconciler, c *kvcachev1alpha1.KVCacheCluster) {
	t.Helper()
	if _, err := r.ensureMtlsSecret(context.Background(), c); err != nil {
		t.Fatal(err)
	}
	if _, err := r.ensureEtcdAccessSecret(context.Background(), c); err != nil {
		t.Fatal(err)
	}
}

func noMode(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil }

// A spec without tenantAccess changes nothing in a cluster that is there. Where nothing is
// known about nodes, nobody gets in who is not listed: to let everybody in by mistake is
// worse than to let nobody in, and nobody would notice.
func TestWhomAClusterLetsInThatDoesNotSay(t *testing.T) {
	day := func(d int) metav1.Time { return metav1.Time{Time: time.Date(2026, 1, d, 0, 0, 0, 0, time.UTC)} }
	record := func(made int, data ...string) *corev1.ConfigMap {
		cm := &corev1.ConfigMap{ObjectMeta: childObjectMeta(onlyListedCluster(), "tenants"), Data: map[string]string{}}
		cm.UID, cm.CreationTimestamp = "record-1", day(made)
		for i := 0; i < len(data); i += 2 {
			cm.Data[data[i]] = data[i+1]
		}
		return cm
	}
	old := ownedBy(onlyListedCluster(), DesiredStatefulSet(onlyListedCluster(), true, true))
	before := onlyListedCluster()
	before.UID = "uid-before"
	left, nobodys := ownedBy(before, old.DeepCopy()), old.DeepCopy()
	nobodys.OwnerReferences = nil
	strict, undone := old.DeepCopy(), old.DeepCopy()
	setOnlyListed(strict)
	flagged := strict.DeepCopy()
	flagged.Annotations = nil
	undone.Annotations = map[string]string{onlyListedAnnotation: "true"} // kubectl rollout undo
	volume := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Name: "agent-state-demo-nodes-0", Namespace: "kvcache"}}
	const list = `{"schema_version":2,"namespace":"kvcache","version":1,"tenants":[]}`
	const only, anybody = "OnlyListed uid-demo", "AnyCertificate uid-demo"
	for name, x := range map[string]struct {
		there []client.Object
		mode  func(*kvcachev1alpha1.KVCacheClusterSpec)
		want  string
	}{
		"new":                             {want: only},
		"new, with volumes of before":     {there: []client.Object{volume}, want: only},
		"new, and it says so":             {mode: anybodyGetsIn, want: anybody},
		"nodes with the old rule":         {there: []client.Object{old}, want: anybody},
		"nodes with the old rule for now": {there: []client.Object{old}, mode: onlyTheListed, want: anybody},
		"nodes with the new rule":         {there: []client.Object{strict}, want: only},
		"nodes that were changed back":    {there: []client.Object{undone}, want: only},
		"nodes with the flag alone":       {there: []client.Object{flagged}, want: only},

		// Kubernetes removes the nodes of a deleted cluster a while after it. They say nothing about this one.
		"nodes of an earlier cluster":              {there: []client.Object{left}, want: only},
		"nodes of an earlier one, and it says so":  {there: []client.Object{left}, mode: anybodyGetsIn, want: anybody},
		"nodes of nobody":                          {there: []client.Object{nobodys}, want: only},
		"nodes and a record of an earlier cluster": {there: []client.Object{record(1, fromStartKey, "no", modeKey, "AnyCertificate uid-before"), left}, want: only},

		// An operator that did not know this yet has made the record.
		"an earlier operator": {there: []client.Object{record(3, fromStartKey, "no"), old}, want: anybody},
		"an even earlier one": {there: []client.Object{record(3, tenantListKey, list), old}, want: anybody},
		// It does not say of which cluster it is: one from a backup is newer than the cluster, too.
		"an earlier operator, no nodes":                {there: []client.Object{record(3, fromStartKey, "no")}, want: only},
		"an earlier operator, in the same second":      {there: []client.Object{record(2, fromStartKey, "no")}, want: only},
		"an even earlier one, no nodes":                {there: []client.Object{record(3, tenantListKey, list)}, want: only},
		"an earlier operator, but strict":              {there: []client.Object{record(3, fromStartKey, yes)}, want: only},
		"an earlier operator, strict nodes":            {there: []client.Object{record(3, fromStartKey, "no"), strict}, want: only},
		"an earlier operator, and an earlier cluster":  {there: []client.Object{record(1, fromStartKey, "no")}, want: only},
		"nothing is in the record":                     {there: []client.Object{record(3)}, want: only},
		"an earlier operator, new, and it says so":     {there: []client.Object{record(1, fromStartKey, "no")}, mode: anybodyGetsIn, want: anybody},
		"an earlier cluster of that name":              {there: []client.Object{record(1, fromStartKey, "no", modeKey, "AnyCertificate uid-before")}, want: only},
		"a record of an earlier one, nodes of this":    {there: []client.Object{record(1, fromStartKey, "no", modeKey, "OnlyListed uid-before"), old}, want: anybody},
		"what nobody can read":                         {there: []client.Object{record(3, fromStartKey, yes, modeKey, "anybody uid-demo")}, want: only},
		"what nobody can read, not from the start":     {there: []client.Object{record(3, fromStartKey, "no", modeKey, "OnlyListed")}, want: only},
		"what nobody can read, nodes with the old one": {there: []client.Object{record(3, fromStartKey, "no", modeKey, "OnlyListed"), old}, want: anybody},

		// The record can be one from a backup. It does not let everybody in where nobody asks for that.
		"a backup, strict nodes":            {there: []client.Object{record(3, fromStartKey, "no", modeKey, anybody), strict}, want: only},
		"a backup, undone nodes":            {there: []client.Object{record(3, fromStartKey, "no", modeKey, anybody), undone}, want: only},
		"it is about to let everybody in":   {there: []client.Object{record(3, fromStartKey, "no", modeKey, anybody), strict}, mode: anybodyGetsIn, want: anybody},
		"restored as the README says":       {there: []client.Object{record(3, fromStartKey, "no", modeKey, "")}, want: only},
		"restored, nodes with the old rule": {there: []client.Object{record(3, fromStartKey, "no", modeKey, ""), old}, want: anybody},

		// Once it is written down, that counts.
		"it was the old rule":             {there: []client.Object{record(3, fromStartKey, "no", modeKey, anybody)}, want: anybody},
		"it was the new rule":             {there: []client.Object{record(3, fromStartKey, "no", modeKey, only)}, want: only},
		"somebody has replaced the nodes": {there: []client.Object{record(3, fromStartKey, "no", modeKey, only), old}, want: only},
	} {
		c := onlyListedCluster()
		c.CreationTimestamp = day(2)
		noMode(&c.Spec)
		if x.mode != nil {
			x.mode(&c.Spec)
		}
		_, cli := newReconciler(t, append(x.there, c)...)
		cli = withUIDs(cli)
		for range 2 {
			got, err := ensureTenantRecord(context.Background(), cli, cli, c)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if kept := recordOf(t, cli).Data[modeKey]; got.Data[modeKey] != x.want || kept != x.want {
				t.Errorf("%s: %q, the record says %q; want %q", name, got.Data[modeKey], kept, x.want)
			}
			quiet := c.DeepCopy()
			noMode(&quiet.Spec)
			if got := wantsOnlyListed(quiet, got); got != (x.want == only) {
				t.Errorf("%s: only who is listed gets in: %v", name, got)
			}
		}
	}
}

// Where the record could not be read, too.
func TestWithoutARecordOnlyWhoIsListedGetsIn(t *testing.T) {
	c := onlyListedCluster()
	noMode(&c.Spec)
	if !wantsOnlyListed(c, &corev1.ConfigMap{}) {
		t.Error("everybody gets in")
	}
	c.Status.Conditions = []metav1.Condition{{Type: conditionOnlyListed, Status: metav1.ConditionFalse, Reason: reasonNotReady}}
	if p := planTenantAccess(c, nil, nil, nil); p.onlyListed || !slices.Contains(p.missing, expectedCallsConditionType) {
		t.Errorf("nobody has compared the calls: %+v", p)
	}
}

// What the spec says counts, and what it said last stays when it does not say it any more.
func TestTheModeStaysWhenTheSpecDoesNotSayItAnyMore(t *testing.T) {
	r, l := newClusterTest(t, listedAs("a", "1", ""))
	l.editCluster(noMode)
	if _, err := l.reconcile(); err != nil { // the one that makes the nodes is not always first
		t.Fatal(err)
	}
	pass := func(when string, strict bool) {
		t.Helper()
		both(t, r, l)
		both(t, r, l)
		sts := nodesOf(t, l.cli)
		if sts == nil || hasFlag(sts) != strict || (sts.Annotations[onlyListedAnnotation] != "") != strict {
			t.Fatalf("%s: want %v; the nodes are %+v, the condition is %+v", when, strict, sts, l.condition("OnlyListedTenants"))
		}
		if c := l.condition("OnlyListedTenants"); (c != nil) != strict {
			t.Errorf("%s: %+v", when, c)
		}
	}
	remove := func(o client.Object) {
		t.Helper()
		if err := l.cli.Delete(context.Background(), o); err != nil {
			t.Fatal(err)
		}
	}
	pass("new", true)
	l.expect("a new tenant", "a", "DataBound", "True", 1, "")
	if c := l.condition("TenantListCurrent"); c == nil {
		t.Error("nobody looks whether the list is too old")
	}

	remove(nodesOf(t, l.cli))
	pass("the nodes were deleted", true)
	remove(recordOf(t, l.cli))
	pass("the record was deleted", true)

	// Somebody applies what the nodes were before, without the flag and the annotation.
	sts := nodesOf(t, l.cli)
	sts.Annotations = nil
	sts.Spec = DesiredStatefulSet(l.cluster, true, true).Spec
	if err := l.cli.Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	pass("somebody has replaced the nodes", true)

	l.editCluster(anybodyGetsIn)
	pass("anybody", false)
	l.editCluster(noMode)
	pass("anybody, and it does not say so any more", false)
	remove(nodesOf(t, l.cli))
	pass("those nodes were deleted", false)
}

// Somebody prepares an old cluster for the mode and gives up: then it goes on as before.
func TestAChangeThatHasNotBegunCanBeTakenBack(t *testing.T) {
	c := onlyListedCluster()
	old := ownedBy(c, DesiredStatefulSet(c, true, true))
	noMode(&c.Spec)
	r, cli := newReconciler(t, c, old)
	r.Client = withUIDs(cli)
	for _, x := range []struct {
		when string
		mode func(*kvcachev1alpha1.KVCacheClusterSpec)
	}{{"an old cluster", noMode}, {"it waits for the calls", onlyTheListed}, {"taken back", noMode}} {
		change(t, cli, c, x.mode)
		reconcileOnce(t, r, c)
		if hasFlag(nodesOf(t, cli)) {
			t.Errorf("%s: the nodes have changed", x.when)
		}
		if got := recordOf(t, cli).Data[modeKey]; got != "AnyCertificate uid-demo" {
			t.Errorf("%s: the record says %q", x.when, got)
		}
	}
}

// A cluster is made again right after it was deleted. The nodes of the one before are still
// there, and they let everybody in.
func TestTheNodesOfADeletedClusterDoNotOpenTheNextOne(t *testing.T) {
	for name, x := range map[string]struct {
		listFirst, onVolume bool
		mode                func(*kvcachev1alpha1.KVCacheClusterSpec)
	}{
		"the list first":              {true, true, noMode},
		"the nodes first":             {false, true, noMode},
		"the list first, no volumes":  {true, false, noMode},
		"the nodes first, no volumes": {false, false, noMode},
		"it asks for the mode":        {false, true, onlyTheListed},
		"nothing else is waited for": {false, false, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			noMode(s)
			s.ByoEtcd, s.EtcdEndpoints = true, []string{"http://etcd:2379"}
		}},
	} {
		c := onlyListedCluster()
		x.mode(&c.Spec)
		if !x.onVolume {
			no := false
			c.Spec.AgentState = &kvcachev1alpha1.AgentStateSpec{Enabled: &no}
		}
		before := c.DeepCopy()
		before.UID = "uid-before"
		left := ownedBy(before, DesiredStatefulSet(before, x.onVolume, true))
		left.Status = appsv1.StatefulSetStatus{Replicas: 2, ReadyReplicas: 2, UpdatedReplicas: 2}
		r, cli := newReconciler(t, c)
		withSecrets(t, r, c)
		if err := cli.Create(context.Background(), left); err != nil {
			t.Fatal(err)
		}
		opened := func(o client.Object) {
			if cm, ok := o.(*corev1.ConfigMap); ok && strings.HasPrefix(cm.Data[modeKey], "AnyCertificate") {
				t.Errorf("%s: %q is written", name, cm.Data[modeKey])
			}
		}
		cli = onUpdate(withUIDs(cli), opened)
		pass := func() { // an operator that has just started
			t.Helper()
			r = &KVCacheClusterReconciler{Client: cli, Scheme: r.Scheme}
			l := &listTest{t, &TenantListReconciler{Client: cli, Etcd: &memListEtcd{}}, cli, nil, c}
			for i := range 4 {
				if (i%2 == 0) == x.listFirst {
					if _, err := l.reconcile(); err != nil {
						t.Fatalf("%s: %v", name, err)
					}
				} else {
					reconcileOnce(t, r, c)
				}
			}
		}
		was := nodesOf(t, cli)
		pass()
		if is := nodesOf(t, cli); is == nil || is.ResourceVersion != was.ResourceVersion {
			t.Errorf("%s: the nodes of the other cluster have changed: %+v", name, is)
		}
		if s := liveCluster(t, cli, c).Status; !hasCondition(s.Conditions, "Ready", "False", "NotOwned") || s.NodesActive+s.NodesJoining != 0 {
			t.Errorf("%s: it takes those nodes for its own: %+v", name, s)
		}
		again, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
		if err != nil || again.RequeueAfter == 0 || again.RequeueAfter > heldRequeueInterval {
			t.Errorf("%s: nobody says when they are gone, but it looks again after %v: %v", name, again.RequeueAfter, err)
		}
		if err := cli.Delete(context.Background(), nodesOf(t, cli)); err != nil {
			t.Fatal(err)
		}
		pass()
		if !hasFlag(nodesOf(t, cli)) || recordOf(t, cli).Data[modeKey] != "OnlyListed uid-demo" {
			t.Errorf("%s: everybody gets in, the record is %v", name, recordOf(t, cli).Data)
		}
		if s := liveCluster(t, cli, c).Status; hasCondition(s.Conditions, "Ready", "False", "NotOwned") {
			t.Errorf("%s: %+v", name, s.Conditions)
		}
	}
}

func hasCondition(all []metav1.Condition, typ string, status metav1.ConditionStatus, reason string) bool {
	c := meta.FindStatusCondition(all, typ)
	return c != nil && c.Status == status && c.Reason == reason
}

func onUpdate(cli client.Client, look func(client.Object)) client.Client {
	return interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
		Update: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			look(o)
			return w.Update(ctx, o, opts...)
		}})
}

// The record is first. Otherwise the operator could end between the two, and after that
// a spec that does not say it would mean the other mode.
func TestTheRecordKnowsTheModeBeforeTheNodesDo(t *testing.T) {
	atOnce := func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed", WithoutExpectedCalls: "a test"}
	}
	for _, x := range []struct {
		to, from func(*kvcachev1alpha1.KVCacheClusterSpec)
		want     string
	}{{anybodyGetsIn, atOnce, "AnyCertificate uid-demo"}, {atOnce, anybodyGetsIn, "OnlyListed uid-demo"}} {
		c := onlyListedCluster()
		x.from(&c.Spec)
		r, cli := newReconciler(t, c)
		cli = withUIDs(cli)
		r.Client = cli
		reconcileOnce(t, r, c)
		setConditions(t, cli, c, "True", "SetUp", "EtcdAccessControl")
		change(t, cli, c, x.to)
		before := hasFlag(nodesOf(t, cli))
		seen := ""
		r.Client = onUpdate(cli, func(o client.Object) {
			if _, ok := o.(*appsv1.StatefulSet); ok && o.GetName() == "demo-nodes" && seen == "" {
				seen = recordOf(t, cli).Data[modeKey]
			}
		})
		reconcileOnce(t, r, c)
		if hasFlag(nodesOf(t, cli)) == before || seen != x.want {
			t.Errorf("the nodes have changed: %v; the record said %q, want %q", hasFlag(nodesOf(t, cli)) != before, seen, x.want)
		}

		// And the nodes stay as they are if it cannot be written.
		setConditions(t, cli, c, "True", "SetUp", "EtcdAccessControl")
		change(t, cli, c, x.from)
		before = hasFlag(nodesOf(t, cli))
		r.Client = interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
			Update: func(ctx context.Context, w client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
				if _, ok := o.(*corev1.ConfigMap); ok && o.GetName() == "demo-tenants" {
					return errors.New("no")
				}
				return w.Update(ctx, o, opts...)
			}})
		_, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
		if err == nil || hasFlag(nodesOf(t, cli)) != before {
			t.Errorf("without the record: %v, the nodes have changed: %v", err, hasFlag(nodesOf(t, cli)) != before)
		}
	}
}

// A new cluster that cannot have the mode gets no nodes. Whoever has not asked for the mode
// has to hear where it comes from.
func TestANewClusterThatCannotHaveTheModeSaysWhy(t *testing.T) {
	for _, x := range []struct {
		mode func(*kvcachev1alpha1.KVCacheClusterSpec)
		hint bool
	}{{noMode, true}, {onlyTheListed, false}} {
		r, l := newClusterTest(t)
		l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { x.mode(s); s.NixlBackend = "tcp" })
		both(t, r, l)
		if sts := nodesOf(t, l.cli); sts != nil {
			t.Fatalf("there are nodes: %+v", sts)
		}
		c := l.condition("OnlyListedTenants")
		if c == nil || c.Reason != "Held" || !strings.Contains(c.Message, "spec.nixlBackend: loopback") ||
			strings.Contains(c.Message, "spec.tenantAccess.mode: AnyCertificate") != x.hint {
			t.Errorf("hint %v: %+v", x.hint, c)
		}
		l.editCluster(anybodyGetsIn)
		both(t, r, l)
		if sts := nodesOf(t, l.cli); sts == nil || hasFlag(sts) || l.condition("OnlyListedTenants") != nil {
			t.Errorf("it lets everybody in now: %+v", sts)
		}
	}
}
