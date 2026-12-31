package controller

import (
	"bytes"
	"context"
	"crypto/tls"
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

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// onlyListedCluster has all that a node needs to let in only whom the list names.
func onlyListedCluster() *kvcachev1alpha1.KVCacheCluster {
	c := sampleCluster()
	c.UID = "uid-demo"
	c.Spec.NixlBackend, c.Spec.NodeReplicas, c.Spec.TenantListMaxAgeSeconds = "", 2, seconds(60)
	c.Spec.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
	return c
}

func setConditions(t *testing.T, cli client.Client, o client.Object, status metav1.ConditionStatus, reason string, types ...string) {
	t.Helper()
	if err := cli.Get(context.Background(), client.ObjectKeyFromObject(o), o); err != nil {
		t.Fatal(err)
	}
	conditions := func() *[]metav1.Condition {
		if x, ok := o.(*kvcachev1alpha1.KVCacheTenant); ok {
			return &x.Status.Conditions
		}
		return &o.(*kvcachev1alpha1.KVCacheCluster).Status.Conditions
	}()
	for _, typ := range types {
		meta.SetStatusCondition(conditions, metav1.Condition{Type: typ, Status: status, Reason: reason, ObservedGeneration: o.GetGeneration()})
	}
	if err := cli.Status().Update(context.Background(), o); err != nil {
		t.Fatal(err)
	}
}

func nodesOf(t *testing.T, cli client.Client) *appsv1.StatefulSet {
	t.Helper()
	var sts appsv1.StatefulSet
	if err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: "demo-nodes"}, &sts); err != nil {
		if client.IgnoreNotFound(err) == nil {
			return nil
		}
		t.Fatal(err)
	}
	return &sts
}

func hasFlag(sts *appsv1.StatefulSet) bool {
	return sts != nil && slices.Contains(sts.Spec.Template.Spec.Containers[0].Args, "--only-listed-tenants")
}

func TestTheNodesOfAClusterChangeWhenNothingIsMissing(t *testing.T) {
	c := onlyListedCluster()
	c.Spec.TenantAccess = nil
	a, elsewhere, deleted := listedAs("a", "1", "acme", "x"), listedAs("b", "2", ""), listedAs("c", "3", "")
	elsewhere.Spec.ClusterRef = "other"
	deleted.Finalizers, deleted.DeletionTimestamp = []string{"example.org/wait"}, &metav1.Time{Time: metav1.Now().Time}
	r, cli := newReconciler(t, c, a, elsewhere, deleted)
	r.EtcdAccess = &fakeEtcdAccess{}
	var again time.Duration
	step := func(when string, want bool) *appsv1.StatefulSet {
		t.Helper()
		res, err := r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(c)})
		if err != nil {
			t.Fatal(err)
		}
		again = res.RequeueAfter
		sts := nodesOf(t, cli)
		if hasFlag(sts) != want {
			t.Errorf("%s: the flag is there: %v, want %v", when, !want, want)
		}
		return sts
	}
	step("not wanted", false)
	etcd := &appsv1.StatefulSet{}
	if err := cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: "demo-etcd"}, etcd); err != nil {
		t.Fatal(err)
	}
	etcd.Status.ReadyReplicas = 1
	if err := cli.Status().Update(context.Background(), etcd); err != nil {
		t.Fatal(err)
	}
	step("etcd is ready", false)
	setConditions(t, cli, a, "True", "Bound", "DataBound", "IdentitiesPublished")
	setConditions(t, cli, c, "True", "Kept", "ExpectedCallsKept", "ExpectedCallsCompared")
	step("still not wanted", false)
	if again != mtlsRotationCheckInterval {
		t.Errorf("nothing is missing: looks again after %s", again)
	}

	mode := func(mode string) func(*kvcachev1alpha1.KVCacheClusterSpec) {
		return func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: mode}
		}
	}
	change(t, cli, c, mode("AnyCertificate"))
	step("the other mode", false)
	change(t, cli, c, mode("OnlyListed"))
	setConditions(t, cli, a, "False", "NeedsApproval", "IdentitiesPublished")
	step("an identity is not approved", false)
	if again > time.Minute { // nobody tells it when that changes
		t.Errorf("an identity is not approved: looks again after %s", again)
	}
	change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.Image = "next" })
	if sts := step("other changes do not wait", false); sts.Spec.Template.Spec.Containers[0].Image != "next" {
		t.Error("the image is not changed")
	}
	setConditions(t, cli, a, "True", "Bound", "IdentitiesPublished")
	step("nothing is missing", true)

	// It stays, whatever happens to what was needed for the change.
	setConditions(t, cli, a, "False", "NeedsApproval", "DataBound", "IdentitiesPublished")
	setConditions(t, cli, c, "False", "CallsChange", "ExpectedCallsKept", "ExpectedCallsCompared")
	step("a new tenant is not approved", true)

	// Without these the nodes would not start. So they stay as they are.
	for name, breaks := range map[string]func(*kvcachev1alpha1.KVCacheClusterSpec){
		"other transport": func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NixlBackend = "tcp" },
	} {
		change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) { breaks(s); s.Image, s.NodeReplicas = "broken", 1 })
		sts := step(name, true)
		if got := sts.Spec.Template.Spec.Containers[0].Image; got != "next" || *sts.Spec.Replicas != 1 {
			t.Errorf("%s: %s, %d replicas; want next, 1", name, got, *sts.Spec.Replicas)
		}
		change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			s.NixlBackend, s.Image = "loopback", "next"
		})
		step(name+": repaired", true)
	}
	change(t, cli, c, mode("AnyCertificate"))
	step("back", false)
}

func TestWhatIsMissingForOnlyListed(t *testing.T) {
	calls := []string{"ExpectedCallsKept", "ExpectedCallsCompared"}
	old := DesiredStatefulSet(onlyListedCluster(), true, true)
	is := old.DeepCopy()
	setOnlyListed(is)
	tenant := func(generation int64, status metav1.ConditionStatus) []kvcachev1alpha1.KVCacheTenant {
		a := listedAs("a", "1", "")
		a.Generation = generation
		for _, typ := range []string{"DataBound", "IdentitiesPublished"} {
			meta.SetStatusCondition(&a.Status.Conditions, metav1.Condition{Type: typ, Status: status, ObservedGeneration: 1})
		}
		return []kvcachev1alpha1.KVCacheTenant{*a}
	}
	const ofA = "DataBound of KVCacheTenant a, IdentitiesPublished of KVCacheTenant a"
	for name, x := range map[string]struct {
		change func(*kvcachev1alpha1.KVCacheCluster)
		live   *appsv1.StatefulSet
		etcd   string // its access control, if not True

		unapproved []string
		tenants    []kvcachev1alpha1.KVCacheTenant
		want       tenantAccessPlan
	}{
		"old nodes":                  {live: old, want: tenantAccessPlan{missing: calls}},
		"it says why not":            {live: old, change: func(c *kvcachev1alpha1.KVCacheCluster) { c.Spec.TenantAccess.WithoutExpectedCalls = "none yet" }, want: tenantAccessPlan{onlyListed: true}},
		"new":                        {want: tenantAccessPlan{onlyListed: true}},
		"new, open etcd":             {etcd: "False", want: tenantAccessPlan{onlyListed: true, hold: true, missing: []string{"EtcdAccessControl"}}},
		"new, their own etcd":        {etcd: "False", change: func(c *kvcachev1alpha1.KVCacheCluster) { c.Spec.ByoEtcd = true }, want: tenantAccessPlan{onlyListed: true}},
		"new, etcd is not there yet": {etcd: "none", want: tenantAccessPlan{onlyListed: true}},
		"new, etcd is not ready":     {etcd: "Unknown", want: tenantAccessPlan{onlyListed: true}},
		"new, etcd is to be open": {etcd: "none", change: func(c *kvcachev1alpha1.KVCacheCluster) {
			c.Spec.Etcd = &kvcachev1alpha1.EtcdSpec{AccessControl: "Disabled"}
		}, want: tenantAccessPlan{onlyListed: true, hold: true, missing: []string{"EtcdAccessControl"}}},
		"old nodes, open etcd":              {live: old, etcd: "False", want: tenantAccessPlan{missing: append([]string{"EtcdAccessControl"}, calls...)}},
		"old nodes, etcd is not known":      {live: old, etcd: "Unknown", want: tenantAccessPlan{missing: append([]string{"EtcdAccessControl"}, calls...)}},
		"old nodes, etcd of before":         {live: old, etcd: "none", want: tenantAccessPlan{missing: append([]string{"EtcdAccessControl"}, calls...)}},
		"new, others have been there":       {unapproved: []string{"a", "b"}, want: tenantAccessPlan{onlyListed: true, hold: true, missing: []string{"DataBound of KVCacheTenant a", "DataBound of KVCacheTenant b"}}},
		"old nodes, others have been there": {live: old, unapproved: []string{"a"}, tenants: tenant(1, "False"), want: tenantAccessPlan{missing: append([]string{"DataBound of KVCacheTenant a", "IdentitiesPublished of KVCacheTenant a"}, calls...)}},
		"they go by the list already":       {live: is, unapproved: []string{"a"}, want: tenantAccessPlan{onlyListed: true}},
		"new, another transport":            {change: func(c *kvcachev1alpha1.KVCacheCluster) { c.Spec.NixlBackend = "tcp" }, want: tenantAccessPlan{onlyListed: true, hold: true, missing: []string{"spec.nixlBackend: loopback (tcp does not ask who connects)"}}},
		"new, no limit":                     {change: func(c *kvcachev1alpha1.KVCacheCluster) { c.Spec.TenantListMaxAgeSeconds = nil }, want: tenantAccessPlan{onlyListed: true}},
		"deleted while it waited": {change: func(c *kvcachev1alpha1.KVCacheCluster) {
			c.Status.Conditions = []metav1.Condition{{Type: "OnlyListedTenants", Status: "False", Reason: "NotReady"}}
		}, want: tenantAccessPlan{missing: calls}},
		"deleted afterwards": {change: func(c *kvcachev1alpha1.KVCacheCluster) {
			c.Status.Conditions = []metav1.Condition{{Type: "OnlyListedTenants", Status: "True", Reason: "AllNodes"}}
		}, want: tenantAccessPlan{onlyListed: true}},
		"is, open etcd":    {live: is, etcd: "False", want: tenantAccessPlan{onlyListed: true}},
		"a tenant":         {live: is, tenants: tenant(1, "False"), want: tenantAccessPlan{onlyListed: true}},
		"tenant refused":   {live: old, tenants: tenant(1, "False"), want: tenantAccessPlan{missing: append(strings.Split(ofA, ", "), calls...)}},
		"tenant has news":  {live: old, tenants: tenant(2, "True"), want: tenantAccessPlan{missing: append(strings.Split(ofA, ", "), calls...)}},
		"tenant is listed": {live: old, tenants: tenant(1, "True"), want: tenantAccessPlan{missing: calls}},
		"calls of before the last change": {live: old, change: func(c *kvcachev1alpha1.KVCacheCluster) {
			c.Generation = 2
			for _, typ := range calls {
				meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: typ, Status: "True", ObservedGeneration: 1})
			}
		}, want: tenantAccessPlan{missing: calls}},
	} {
		c := onlyListedCluster()
		if x.change != nil {
			x.change(c)
		}
		if x.etcd != "none" {
			status := metav1.ConditionTrue
			if x.etcd != "" {
				status = metav1.ConditionStatus(x.etcd)
			}
			meta.SetStatusCondition(&c.Status.Conditions, metav1.Condition{Type: "EtcdAccessControl", Status: status})
		}
		got := planTenantAccess(c, x.live, x.tenants, x.unapproved)
		if got.onlyListed != x.want.onlyListed || got.hold != x.want.hold || strings.Join(got.missing, ", ") != strings.Join(x.want.missing, ", ") {
			t.Errorf("%s: %+v, want %+v", name, got, x.want)
		}
	}
}

func TestNewNodesDoNotStartWithTheOldRule(t *testing.T) {
	c := onlyListedCluster()
	c.Spec.NixlBackend = "tcp"
	r, cli := newReconciler(t, c)
	reconcileOnce(t, r, c)
	if sts := nodesOf(t, cli); sts != nil {
		t.Fatalf("made with %q", sts.Spec.Template.Spec.Containers[0].Args)
	}
	change(t, cli, c, func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NixlBackend = "" })
	reconcileOnce(t, r, c)
	if !hasFlag(nodesOf(t, cli)) {
		t.Error("not made with the flag")
	}
}

// Kubernetes restarts the next node once this one is ready. One that has the new rule and no
// list yet lets nobody in, so its open port does not say enough.
func TestNodesWithTheNewRuleAreReadyWhenTheyLetSomebodyIn(t *testing.T) {
	sts := DesiredStatefulSet(sampleCluster(), true, true)
	if p := sts.Spec.Template.Spec.Containers[0].ReadinessProbe; p.TCPSocket == nil || p.HTTPGet != nil {
		t.Errorf("the old rule: %+v; a change would restart the nodes of all clusters", p)
	}
	setOnlyListed(sts)
	p := sts.Spec.Template.Spec.Containers[0].ReadinessProbe
	if p.TCPSocket != nil || p.HTTPGet == nil || p.HTTPGet.Path != "/readyz" || p.HTTPGet.Port.String() != "metrics" {
		t.Errorf("the new rule: %+v", p)
	}
}

// Nodes pass cached KV on to each other only if their certificate says that they are nodes.
func TestTheCertificateOfTheNodesHasTheirID(t *testing.T) {
	c := sampleCluster()
	plan, err := PlanMtlsSecret(c, nil)
	if err != nil {
		t.Fatal(err)
	}
	ids := func(s *corev1.Secret) string {
		leaf, err := parseLeaf(s.Data["tls.crt"])
		if err != nil || len(leaf.URIs) != 1 {
			t.Fatalf("%v, %v", leaf, err)
		}
		return leaf.URIs[0].String()
	}
	if got := ids(plan.Desired); got != "spiffe://demo.kvcache.kvcache/node/demo" {
		t.Errorf("the ID is %q", got)
	}

	// One of an earlier operator, and one of another cluster.
	ca, key := plan.Desired.Data["ca.crt"], plan.Desired.Data["ca.key"]
	other := c.DeepCopy()
	other.Name = "other"
	for name, issue := range map[string]func() ([]byte, []byte){
		"none": func() ([]byte, []byte) {
			crt, k, _, err := issueLeaf("kvcache-demo", dnsNamesFor(c), ca, key, mtlsLeafValidity)
			if err != nil {
				t.Fatal(err)
			}
			return crt, k
		},
		"another": func() ([]byte, []byte) {
			crt, k, _, err := generateLeaf(other, ca, key)
			if err != nil {
				t.Fatal(err)
			}
			return crt, k
		},
	} {
		old := plan.Desired.DeepCopy()
		old.Data["tls.crt"], old.Data["tls.key"] = issue()
		next, err := PlanMtlsSecret(c, old)
		if err != nil || next.Action != MtlsRotateLeaf || !bytes.Equal(next.Desired.Data["ca.crt"], ca) {
			t.Fatalf("%s: %+v, %v; want a new leaf of the same CA", name, next.Action, err)
		}
		if got := ids(next.Desired); got != nodeSpiffeID(c).String() {
			t.Errorf("%s: the ID is %q", name, got)
		}
		if _, err := tls.X509KeyPair(next.Desired.Data["tls.crt"], next.Desired.Data["tls.key"]); err != nil {
			t.Error(name, err)
		}
	}
}

// ---- what the nodes do -----------------------------------------------------

func TestOnlyListedTenantsIsAboutAllNodes(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	pass := func() {
		l.Helper()
		if _, err := l.reconcile(); err != nil {
			l.Fatal(err)
		}
	}
	expect := func(when, typ string, status metav1.ConditionStatus, reason, message string) {
		l.Helper()
		c := l.condition(typ)
		if status == "" {
			if c != nil {
				l.Errorf("%s: %+v", when, c)
			}
		} else if c == nil || c.Status != status || c.Reason != reason || !strings.Contains(c.Message, message) {
			l.Errorf("%s: %s: want %s, %s, %q; got %+v", when, typ, status, reason, message, c)
		}
	}
	const only, current = "OnlyListedTenants", "TenantListCurrent"
	pass()
	expect("not wanted", only, "", "", "")
	expect("no limit", current, "", "", "")

	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.NodeReplicas, s.NixlBackend = 2, ""
		s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed", WithoutExpectedCalls: "a test"}
	})
	sts := DesiredStatefulSet(l.cluster, true, true)
	sts.Generation = 5
	if err := l.cli.Create(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	pass()
	expect("etcd is open", only, "False", "NotReady", "missing: EtcdAccessControl")
	expect("the nodes have no limit yet", current, "", "", "")

	setConditions(t, l.cli, l.cluster, "True", "SetUp", "EtcdAccessControl")
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantListMaxAgeSeconds = seconds(60) })
	pass()
	expect("nothing is missing", only, "False", "Switching", "0 of 2 nodes")
	expect("nobody is there", current, "False", "NotConfirmed", "demo-nodes-0 is not registered in etcd; demo-nodes-1 is")

	nodes := func(change func(*appsv1.StatefulSet)) {
		l.Helper()
		live := nodesOf(t, l.cli)
		change(live)
		status := live.Status
		if err := l.cli.Update(context.Background(), live); err != nil {
			t.Fatal(err)
		}
		live.Status = status
		if err := l.cli.Status().Update(context.Background(), live); err != nil {
			t.Fatal(err)
		}
	}
	process := func(node string, created int64, listed bool, list int64) askingProcess {
		return askingProcess{Node: node, Question: "q", OnlyListed: listed, List: list, MaxAge: 60, id: node, created: created}
	}
	nodes(func(s *appsv1.StatefulSet) { setOnlyListed(s); s.Generation = 6 })
	both := map[string]bool{"demo-nodes-0": true, "demo-nodes-1": true}
	l.etcd.asked = askingNodes{[]askingProcess{process("demo-nodes-1", 1, true, 1)}, both}
	pass()
	expect("one is", only, "False", "Switching", "1 of 2 nodes say that they let in only whom the list names; not yet: demo-nodes-0")
	expect("one asks", current, "False", "NotConfirmed", "demo-nodes-0 has not asked")

	// The last process of a name counts, not one before it, and in no order.
	l.etcd.asked.Processes = []askingProcess{process("demo-nodes-1", 9, true, 1), process("demo-nodes-0", 7, false, 1), process("demo-nodes-0", 3, true, 1)}
	pass()
	expect("a new one with the old rule", only, "False", "Switching", "1 of 2")
	l.etcd.asked.Processes = []askingProcess{process("demo-nodes-1", 9, true, 1), process("demo-nodes-0", 3, false, 1), process("demo-nodes-0", 7, true, 0)}
	pass()
	expect("Kubernetes is not done", only, "False", "Switching", "2 of 2 nodes say that they let in only whom the list names; Kubernetes")
	expect("no list", current, "False", "NotConfirmed", "demo-nodes-0 has no list")
	for name, status := range map[string]appsv1.StatefulSetStatus{
		"of another generation": {ObservedGeneration: 5, Replicas: 2, UpdatedReplicas: 2},
		"one is not restarted":  {ObservedGeneration: 6, Replicas: 2, UpdatedReplicas: 1},
		"one too many":          {ObservedGeneration: 6, Replicas: 3, UpdatedReplicas: 2},
	} {
		nodes(func(s *appsv1.StatefulSet) { s.Status = status })
		pass()
		expect(name, only, "False", "Switching", "Kubernetes")
	}
	nodes(func(s *appsv1.StatefulSet) {
		s.Status = appsv1.StatefulSetStatus{ObservedGeneration: 6, Replicas: 2, UpdatedReplicas: 2}
	})
	pass()
	expect("all", only, "True", "AllNodes", "2 nodes")
	expect("all, but no list", current, "False", "NotConfirmed", "demo-nodes-0 has no list") // it lets nobody in
	l.etcd.asked.Processes[2].List = 1
	pass()
	expect("all have one", current, "True", "Confirmed", "last 60 seconds")

	// The limit in the spec is only that of the nodes once they have restarted.
	limits := func(node0, node1 int64) {
		for i := range l.etcd.asked.Processes {
			p := &l.etcd.asked.Processes[i]
			p.MaxAge = map[string]int64{"demo-nodes-0": node0, "demo-nodes-1": node1}[p.Node]
		}
		pass()
	}
	limits(900, 60)
	expect("one has a longer limit", current, "False", "NotConfirmed", "demo-nodes-0 still goes by 900 seconds, not 60")
	limits(60, 30)
	expect("one has a shorter limit", current, "False", "NotConfirmed", "demo-nodes-1 still goes by 30 seconds, not 60")
	limits(0, 60)
	expect("one has an older image", current, "False", "NotConfirmed", "demo-nodes-0 does not say how long its list counts: its image is older than the operator")
	limits(60, 60)
	expect("all have the limit", current, "True", "Confirmed", "last 60 seconds")
	version := l.kept0().ResourceVersion
	pass()
	if l.kept0().ResourceVersion != version {
		t.Error("written again without a change")
	}
	l.etcd.asked.Registered = map[string]bool{"demo-nodes-0": true}
	pass()
	expect("one is away", current, "False", "NotConfirmed", "demo-nodes-1 is not registered")
	expect("one is away", only, "True", "AllNodes", "") // it still has the rule

	l.etcd.askedErr = errors.New("etcd is away")
	pass()
	expect("etcd is away", only, "Unknown", "NotKnown", "etcd is away")
	expect("etcd is away", current, "Unknown", "NotKnown", "etcd is away")
	l.etcd.askedErr = nil

	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NixlBackend = "tcp" })
	pass()
	expect("would not start", only, "False", "Held", "spec.nixlBackend: loopback (tcp")
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NixlBackend, s.TenantListMaxAgeSeconds = "", nil })
	l.etcd.asked.Registered = both
	limits(900, 900)
	expect("the limit is the default", current, "True", "Confirmed", "last 900 seconds")

	// Nodes with the new rule let nobody in without an answer, also on the way back.
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil })
	for i := range l.etcd.asked.Processes {
		l.etcd.asked.Processes[i].Question = "on the way back"
	}
	pass()
	expect("not wanted any more", only, "", "", "")
	expect("the nodes still have the rule", current, "True", "Confirmed", "last 900 seconds")
	if !strings.Contains(l.etcd.answers, "on the way back") {
		t.Errorf("the nodes got no answer: %s", l.etcd.answers)
	}
	nodes(func(s *appsv1.StatefulSet) { s.Spec = DesiredStatefulSet(l.cluster, true, true).Spec })
	pass()
	expect("no limit any more", current, "", "", "")
}

// The operator leaves the nodes alone while a volume may be of another cluster.
func TestNodesThatWaitForTheirVolumesAreNotOnTheirWay(t *testing.T) {
	c := onlyListedCluster()
	plan := tenantAccessPlan{onlyListed: true}
	is, was := DesiredStatefulSet(c, true, true), DesiredStatefulSet(c, true, true)
	setOnlyListed(is)
	is.Status = appsv1.StatefulSetStatus{Replicas: 2, UpdatedReplicas: 2}
	asked := askingNodes{Processes: []askingProcess{{Node: "demo-nodes-0", OnlyListed: true, created: 1}, {Node: "demo-nodes-1", OnlyListed: true, created: 1}}}
	for _, x := range []struct {
		name   string
		owned  metav1.ConditionStatus
		live   *appsv1.StatefulSet
		asked  askingNodes
		reason string
	}{
		{"new", "False", nil, askingNodes{}, "Held"},
		{"new, not known", "Unknown", nil, askingNodes{}, "Held"},
		{"new, all are its own", "True", nil, askingNodes{}, "Switching"},
		{"new, nobody has looked", "", nil, askingNodes{}, "Switching"},
		{"with the old rule", "False", was, askingNodes{}, "Held"},
		{"they have the rule", "False", is, asked, "AllNodes"},
	} {
		c.Status.Conditions = nil
		if x.owned != "" {
			c.Status.Conditions = []metav1.Condition{{Type: "AgentStateVolumesOwned", Status: x.owned}}
		}
		got := onlyListedCondition(c, x.live, plan, x.asked, nil)
		if got.Reason != x.reason || (x.reason == "Held") != strings.Contains(got.Message, "AgentStateVolumesOwned") {
			t.Errorf("%s: %s, %q; want %s", x.name, got.Reason, got.Message, x.reason)
		}
	}
}

// The whole way: x and the data go from a to b in a cluster where only the list counts.
func TestATenantGetsWhatAnotherOneHadOnceTheNodesAreReady(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"), listedAs("b", "2", "", "y"))
	pass := func() {
		l.Helper()
		if _, err := l.reconcile(); err != nil {
			l.Fatal(err)
		}
	}
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.NodeReplicas, s.NixlBackend, s.TenantListMaxAgeSeconds = 1, "", seconds(60)
		s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
	})
	pass()
	const before, gap = "=acme[x] ", "=acme[] "
	l.holds("new", id1+before+id2+"="+id2+"[y]", 1)

	swap := func(from, to string) { // of x
		l.edit(from, func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
		l.edit(to, func(s *kvcachev1alpha1.KVCacheTenantSpec) {
			s.AllowedIdentities = append(s.AllowedIdentities, kvcachev1alpha1.TenantIdentity{CN: "x"})
		})
	}
	node := func(list, first int64) {
		l.etcd.asked = askingNodes{[]askingProcess{{Node: "demo-nodes-0", Question: "q", OnlyListed: true, List: list, First: first, id: "p", created: first}}, nil}
	}
	swap("a", "b")
	pass()
	pass()
	l.holds("no nodes yet", id1+gap+id2+"="+id2+"[y]", 2) // they may be on their way
	l.expect("no nodes yet", "b", "IdentitiesPublished", "False", 2, `CN "x" was one of KVCacheTenant "a": waits until`)
	if c := getCondition(t, l.cli, "b", l.cluster.Namespace, "IdentitiesPublished"); c.Reason != "WaitsForNodes" {
		t.Errorf("the reason is %s", c.Reason)
	}
	sts := DesiredStatefulSet(l.cluster, true, true)
	setOnlyListed(sts)
	if err := l.cli.Create(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	node(2, 1)
	pass()
	l.holds("Kubernetes has not said that this is all", id1+gap+id2+"="+id2+"[y]", 2)
	sts.Status = appsv1.StatefulSetStatus{Replicas: 1, UpdatedReplicas: 1}
	if err := l.cli.Status().Update(context.Background(), sts); err != nil {
		t.Fatal(err)
	}
	pass()
	l.holds("the node has the gap", id1+gap+id2+"="+id2+"[x y]", 3)
	l.expect("the node has the gap", "b", "IdentitiesPublished", "True", 2, "2 identities")

	// The data. a goes away, and b is to have what it stored.
	if err := l.cli.Delete(context.Background(), l.get("a")); err != nil {
		t.Fatal(err)
	}
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = "acme" })
	l.approve(approval(id2, "uid-b", "", "record-1"), kvcachev1alpha1.TenantDataApproval{DataName: "acme", TenantUID: "uid-b",
		FromTenantUID: "uid-a", FreeSince: 4, RecordID: "record-1"})
	node(9, 3)
	pass()
	l.holds("not restarted", id2+"="+id2+"[x y] | acme<uid-a/4", 4)
	l.expect("not restarted", "b", "DataBound", "False", 3, "(kubectl rollout restart statefulset/demo-nodes --namespace kvcache); not yet: demo-nodes-0")
	if c := getCondition(t, l.cli, "b", l.cluster.Namespace, "DataBound"); c.Reason != "WaitsForNodes" {
		t.Errorf("the reason is %s", c.Reason)
	}
	node(4, 4)
	pass()
	l.holds("restarted", id2+"=acme[x y] | "+id2+"<uid-b/5", 5)

	// The mode is to go, but the nodes still have it.
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil })
	id3 := strings.Repeat("3", 32)
	if err := l.cli.Create(context.Background(), listedAs("c", "3", "", "x")); err != nil {
		t.Fatal(err)
	}
	l.approve(approval(id3, "uid-c", "", "record-1"))
	l.let("x@uid-b y@uid-b x@uid-c")
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = s.AllowedIdentities[:1] })
	pass()
	pass()
	l.expect("on the way back", "c", "IdentitiesPublished", "False", 1, `CN "x" was one of KVCacheTenant "b": waits until`)
}

// The nodes let everybody in and are about to change. One that starts next takes its first
// list from etcd, so that must not be one of before somebody lost what another one gets.
func TestWhatIsNotInEtcdYetDoesNotCountForTheNextNodes(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"), listedAs("b", "2", "", "y"))
	if err := l.cli.Create(context.Background(), DesiredStatefulSet(l.cluster, true, true)); err != nil {
		t.Fatal(err)
	}
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
	})
	pass := func() {
		t.Helper()
		// Nobody tells the operator when something else is there that was missing.
		if res, err := l.reconcile(); err != nil || res.RequeueAfter == 0 || res.RequeueAfter > tenantListRetryTime {
			t.Fatalf("%+v, %v", res, err)
		}
	}
	pass()
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities[0].CN = "x" })
	pass()
	l.holds("etcd had the one before", id1+"=acme[] "+id2+"="+id2+"[]", 2)
	pass()
	l.holds("etcd has the gap", id1+"=acme[] "+id2+"="+id2+"[x]", 3)
}

// The mode of the cluster changes while the list is written. The nodes that start then
// must not find a list where an identity has gone to somebody else in the meantime.
func TestAChangeOfTheModeStartsTheListAgain(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"), listedAs("b", "2", "", "y"))
	l.must()
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities[0].CN = "x" })
	l.etcd.put = func() error {
		l.etcd.put = nil
		l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
			s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
		})
		return nil
	}
	if _, err := l.reconcile(); !errors.Is(err, errTenantListChanged) {
		t.Errorf("%v, want %v", err, errTenantListChanged)
	}
	l.holds("the gap", id1+"=acme[] "+id2+"="+id2+"[]", 2)
}

func (l *listTest) kept0() *kvcachev1alpha1.KVCacheCluster {
	l.Helper()
	c, _ := l.kept()
	return c
}
