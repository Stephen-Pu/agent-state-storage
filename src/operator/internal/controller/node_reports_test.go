package controller

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

func TestTheNodesHaveTheSameRule(t *testing.T) {
	raw, err := os.ReadFile("testdata/calls.json")
	var sample struct {
		Rule   int
		Hashed []string `json:"instead_of_acme"`
	}
	if err != nil || json.Unmarshal(raw, &sample) != nil || sample.Rule != callRule || len(sample.Hashed) != 2 {
		t.Fatalf("%v %+v", err, sample)
	}
	list, _ := readCalls(t)
	for _, name := range sample.Hashed {
		if got := list.judge(tenantCall{API: "kv", CN: "acme", Tenant: name}); got.Result != callSame {
			t.Errorf("%s: %+v", name, got)
		}
		if got := list.judge(tenantCall{API: "kv", CN: "beta", Tenant: name}); got.Result != callRefused {
			t.Errorf("%s of somebody else: %+v", name, got)
		}
		// The session API has no hashes: this would be a tenant that is called like that.
		if got := list.judge(tenantCall{API: "session", CN: "acme", Tenant: name}); got.Result != callStillRefused {
			t.Errorf("%s, session: %+v", name, got)
		}
	}
}

// nodes is the etcd of these tests: what the processes of demo-nodes-0 and -1 wrote.
type nodes struct {
	*listTest
	revision int64
}

func (n *nodes) write(node, instance string, change func(*nodeReport)) {
	n.revision++
	p := nodeReport{SchemaVersion: 1, Rule: callRule, Node: node, Instance: instance, Complete: true, created: n.revision}
	for i, old := range n.etcd.reports.Processes {
		if old.Instance == instance {
			p = old
			n.etcd.reports.Processes = slices.Delete(n.etcd.reports.Processes, i, i+1)
			break
		}
	}
	p.ListVersion, p.Round = listOf(n.etcd.body).Version, n.published()
	if change != nil {
		change(&p)
	}
	p.key, p.modified = "/kvcache/identity-checks/demo/"+node+"/"+instance, n.revision
	n.etcd.reports.Processes = append(n.etcd.reports.Processes, p)
	n.etcd.reports.Revision = n.revision
	n.etcd.reports.Registered[node] = true
}

func (n *nodes) holdsRound(when, want string, version, round int64) {
	n.Helper()
	if l := listOf(n.etcd.body); show(l) != want || l.Version != version || n.published() != round {
		n.Errorf("%s: %s, version %d, round %d; want %s, %d, %d", when, show(l), l.Version, n.published(), want, version, round)
	}
}

// published is the round that the nodes know of.
func (n *nodes) published() int64 {
	var l publishedList
	if err := json.Unmarshal([]byte(n.etcd.body), &l); err != nil {
		n.Fatal(err)
	}
	return l.Round
}

func saw(calls ...reportedByNode) func(*nodeReport) {
	return func(p *nodeReport) { p.Calls = append(p.Calls, calls...) }
}

func seen(api, cn, tenant, result string) reportedByNode {
	return reportedByNode{tenantCall: tenantCall{API: api, CN: cn, Tenant: tenant}, Result: result, Live: true}
}

func stopped(p *nodeReport) { p.Last = true }

func (n *nodes) again() { n.write("demo-nodes-0", "a", nil); n.write("demo-nodes-1", "b", nil) }

func (n *nodes) compared(when string, status metav1.ConditionStatus, reason string, parts ...string) callReport {
	n.Helper()
	n.must()
	c := n.condition("ExpectedCallsCompared")
	if c == nil || c.Status != status || c.Reason != reason {
		n.Fatalf("%s: %+v, want %s %s", when, c, status, reason)
	}
	for _, p := range parts {
		if !strings.Contains(c.Message, p) {
			n.Errorf("%s: %q does not say %q", when, c.Message, p)
		}
	}
	r, err := n.report()
	if err != nil {
		n.Fatal(err)
	}
	return r
}

// newNodes returns two nodes that have reported once, after the first round has started.
func newNodes(t *testing.T) *nodes {
	n := &nodes{newListTest(t, listedAs("a", "1", "x", "x")), 100}
	n.etcd.reports.Registered = map[string]bool{}
	n.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.NodeReplicas = 2
		s.ExpectedCalls = []kvcachev1alpha1.ExpectedCall{{API: "session", CN: "x"}, {API: "kv", CN: "x", Tenant: "x"}}
	})
	n.must()
	n.again()
	return n
}

func TestNodesConfirm(t *testing.T) {
	n := newNodes(t)
	n.etcd.reports.Processes = nil
	n.compared("nobody has reported", "False", "NotConfirmed", "0 of 2 nodes")
	n.again()
	r := n.compared("nobody has called", "True", "Compared", "2 of 2 nodes", "version 1", "0 of 2 expected calls", "only the processes that reported")
	if len(r.Nodes) != 2 || r.Nodes[0] != (reportedNode{"demo-nodes-0", nodeCompared}) || r.Calls[0].Seen != "" {
		t.Errorf("%+v", r)
	}
	if res, err := n.reconcile(); err != nil || res.RequeueAfter == 0 {
		t.Errorf("not looked at again: %+v %v", res, err)
	}

	hashed := insteadOf("x")[0]
	old := seen("kv", "x", hashed, callSame)
	old.Live = false
	n.write("demo-nodes-0", "a", saw(seen("session", "x", "", callSame)))
	n.write("demo-nodes-1", "b", saw(old))
	r = n.compared("each has seen one", "True", "Compared", "2 of 2 expected calls")
	if r.Calls[0].Seen != "live" || r.Calls[1].Seen != "earlier" {
		t.Errorf("%+v", r.Calls)
	}
	n.write("demo-nodes-0", "a", saw(seen("kv", "x", hashed, callSame)))
	for range 2 { // whichever comes first
		if r = n.compared("live as well", "True", "Compared"); r.Calls[1].Seen != "live" {
			t.Errorf("%+v", r.Calls)
		}
		slices.Reverse(n.etcd.reports.Processes)
	}

	for want, change := range map[string]func(*nodeReport){
		nodeOtherVersion: func(p *nodeReport) { p.ListVersion++ },
		nodeOtherRule:    func(p *nodeReport) { p.Rule++ },
		nodeMissesCalls:  func(p *nodeReport) { p.Complete = false },
		nodeUnreadable:   func(p *nodeReport) { p.SchemaVersion++ },
		nodeStopped:      stopped,
	} {
		n := newNodes(t)
		n.compared("before "+want, "True", "Compared")
		n.write("demo-nodes-1", "b", change)
		if r := n.compared(want, "False", "NotConfirmed", "1 of 2 nodes"); r.Nodes[1].State != want {
			t.Errorf("%s: %+v", want, r.Nodes)
		}
	}
	n.etcd.reports.Registered = map[string]bool{"demo-nodes-0": true}
	if r := n.compared("cut off from etcd", "False", "NotConfirmed"); r.Nodes[1].State != nodeAway {
		t.Errorf("%+v", r.Nodes)
	}
}

// The list stays the same. So a node has to be told, or it would say again that it has
// got a call, which came before.
func TestCallsOfTheRoundBefore(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-0", "a", saw(seen("session", "x", "", callSame)))
	r := n.compared("in the first round", "True", "Compared", "1 of 2 expected calls were seen, 1 of them in this round")
	first, record := n.published(), n.record()
	if r.Calls[0].Seen != "live" || first == 0 || r.Round.ID != first {
		t.Fatalf("%+v, published %d", r, first)
	}

	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 1, Reason: "x"})
	res, err := n.reconcile()
	if err != nil || res.RequeueAfter != roundStartTime || n.published() != first {
		t.Fatalf("%+v %v, published %d", res, err, n.published())
	}
	n.write("demo-nodes-0", "a", nil) // knows nothing of it
	n.write("demo-nodes-1", "b", nil)
	r = n.compared("reports, but not in this round", "False", "NotConfirmed", "0 of 2 nodes", "1 of 2 expected calls were seen, 0 of them in this round")
	if r.Nodes[0].State != nodeNotInRound || r.Calls[0].Seen != "earlier" {
		t.Errorf("%+v", r)
	}
	if second := n.published(); second == first || second != r.Round.ID {
		t.Errorf("published %d, then %d; the report is about %d", first, second, r.Round.ID)
	}
	if now := n.record(); now.ResourceVersion != record.ResourceVersion {
		t.Error("a round is no new list")
	}

	n.again()
	n.write("demo-nodes-0", "a", func(p *nodeReport) { p.Calls[0].Live = false })
	if r = n.compared("nobody has called since", "True", "Compared", "0 of them in this round"); r.Calls[0].Seen != "earlier" {
		t.Errorf("%+v", r.Calls)
	}
	n.write("demo-nodes-0", "a", func(p *nodeReport) { p.Calls[0].Live = true })
	if r = n.compared("the same call once more", "True", "Compared", "1 of them in this round"); r.Calls[0].Seen != "live" {
		t.Errorf("%+v", r.Calls)
	}

	// The list gets to the nodes although the report cannot be read, and the round stays.
	now := n.published()
	n.r.APIReader = interceptor.NewClient(n.cli.(client.WithWatch), interceptor.Funcs{
		Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
			if key.Name == "demo-expected-calls" {
				return context.DeadlineExceeded
			}
			return c.Get(ctx, key, o, opts...)
		}})
	n.let("")
	if _, err := n.reconcile(); err == nil {
		t.Error("no error")
	}
	n.holdsRound("the identity is withdrawn", id1+"=x[]", 2, now)
	n.r.APIReader = nil

	// Without expected calls there is no round.
	n.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.ExpectedCalls = nil })
	n.must()
	if n.published() != 0 {
		t.Errorf("published %d", n.published())
	}
	n.holds("no round", id1+"=x[]", 2)
}

// The numbers of nodes that have another list say nothing about this one.
func TestNodesDisagree(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-1", "b", saw(seen("session", "x", "", callRefused)))
	r := n.compared("a node would refuse it", "False", "ResultsDiffer", "1 result is not")
	if len(r.Differ) != 1 || r.Differ[0].Node != "demo-nodes-1" || r.Differ[0].Result != callRefused || r.Differ[0].Expected != callSame ||
		r.Calls[0].Seen != "" {
		t.Errorf("%+v", r)
	}
	n.write("demo-nodes-1", "b", func(p *nodeReport) { p.ListVersion-- })
	n.compared("with another list", "False", "NotConfirmed", "0 results are not")
}

func TestUnexpectedCalls(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-0", "a", saw(seen("kv", "y", "y", callRefused), seen("session", "y", "z", callStillRefused)))
	n.write("demo-nodes-1", "b", saw(seen("kv", "y", "y", callRefused)))
	r := n.compared("a call that nobody has listed", "False", "UnexpectedCalls", "1 call is not expected")
	if len(r.Unexpected) != 1 || r.Unexpected[0].CN != "y" || r.Unexpected[0].Result != callRefused {
		t.Errorf("%+v", r.Unexpected)
	}

	// It stays when nobody has it any more, and in a new round.
	n.etcd.reports.Processes = nil
	n.write("demo-nodes-0", "c", nil)
	n.write("demo-nodes-1", "d", nil)
	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 1, Reason: "again"})
	n.must()
	n.write("demo-nodes-0", "c", nil)
	n.write("demo-nodes-1", "d", nil)
	n.compared("it is not forgotten", "False", "UnexpectedCalls")

	n.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.ExpectedCalls = append(s.ExpectedCalls, kvcachev1alpha1.ExpectedCall{API: "kv", CN: "y", Tenant: "y"})
	})
	r = n.compared("now somebody has listed it", "True", "Compared")
	if c := n.condition("ExpectedCallsKept"); c.Status != "False" || len(r.Unexpected) != 0 {
		t.Errorf("to list a call is not to accept what happens to it: %+v %+v", c, r.Unexpected)
	}
}

func (n *nodes) round(r kvcachev1alpha1.ExpectedCallsRound) {
	n.Helper()
	n.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.ExpectedCallsRound = &r })
}

// The calls that a process saw last are lost with it. No later report brings them back.
func TestAProcessEndsWithoutItsLastReport(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-1", "b2", nil)
	r := n.compared("b is gone", "False", "CallsMissing", "1 process ended without")
	if len(r.Missing) != 1 || r.Missing[0].Instance != "b" || r.Missing[0].Node != "demo-nodes-1" {
		t.Fatalf("%+v", r.Missing)
	}
	upTo := r.Missing[0].No

	// Neither does another list. Nobody knows whether b still takes calls.
	n.create(listedAs("b", "2", "", "y"))
	n.approve(approval("x", "uid-a", "", "record-1"), approval(id2, "uid-b", "", "record-1"))
	n.must()
	n.write("demo-nodes-0", "a", nil)
	n.write("demo-nodes-1", "b2", nil)
	n.compared("another list", "False", "CallsMissing", "version 2")

	// Somebody has seen to it that b has ended, and starts again.
	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 1, Reason: "b ran out of memory", EndedUpTo: upTo})
	r = n.compared("a new round", "False", "NotConfirmed", "0 of 2 nodes")
	if r.Nodes[0].State != nodeNotInRound || r.Round.Number != 1 || r.Round.Started.IsZero() ||
		len(r.EarlierRounds) != 1 || r.EarlierRounds[0].Missing != 1 || len(r.Missing) != 0 {
		t.Errorf("%+v", r)
	}
	n.write("demo-nodes-0", "a", nil)
	n.compared("one node is in it", "False", "NotConfirmed", "1 of 2 nodes")
	n.write("demo-nodes-1", "b2", nil)
	n.compared("both are in it", "True", "Compared")
	if got := n.etcd.instances(); got != "a b2" {
		t.Errorf("reports in etcd: %s", got)
	}

	// It was not true.
	n.write("demo-nodes-1", "b", func(p *nodeReport) { p.created = 1 })
	n.compared("b is still there", "False", "CallsMissing")
	n.etcd.reports.Processes = slices.DeleteFunc(n.etcd.reports.Processes, func(p nodeReport) bool { return p.Instance == "b" })
	n.compared("b is really gone", "True", "Compared")

	// The next one needs a word of its own, although it was there when that was said.
	n.write("demo-nodes-1", "b3", nil)
	n.compared("b2 is gone, too", "False", "CallsMissing")
	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 2, Reason: "x", EndedUpTo: 1 << 40})
	n.must()
	n.write("demo-nodes-0", "a", nil)
	n.write("demo-nodes-1", "b3", nil)
	n.compared("the future cannot be vouched for", "False", "CallsMissing")
}

// Only those count as ended that somebody has read about.
func TestOneOfTwoProcessesHasEnded(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-1", "b2", nil)
	n.compared("b is gone", "False", "CallsMissing", "1 process ended")
	n.write("demo-nodes-0", "a2", nil)
	r := n.compared("a is gone, too", "False", "CallsMissing", "2 processes ended")
	if len(r.Missing) != 2 || r.LastMissing != 2 {
		t.Fatalf("%+v", r.Missing)
	}
	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 1, Reason: "x", EndedUpTo: 1})
	r = n.compared("b has ended", "False", "CallsMissing", "1 process ended")
	if len(r.Missing) != 1 || r.Missing[0] != (missingProcess{2, "demo-nodes-0", "a"}) {
		t.Errorf("%+v", r.Missing)
	}
}

func TestReportThatSomebodyHasDamaged(t *testing.T) {
	n := newNodes(t)
	n.compared("before", "True", "Compared")
	for what, round := range map[string]string{
		"nobody knows when the round began":       `{"number":0,"startedAt":"x"}`,
		"nobody knows which round the nodes have": `{"number":0,"startedAt":1}`,
	} {
		var cm corev1.ConfigMap
		key := types.NamespacedName{Namespace: "kvcache", Name: "demo-expected-calls"}
		if err := n.cli.Get(context.Background(), key, &cm); err != nil {
			t.Fatal(err)
		}
		cm.Data["report.json"] = `{"round":` + round + `}`
		if err := n.cli.Update(context.Background(), &cm); err != nil {
			t.Fatal(err)
		}
		if r := n.compared(what, "False", "NotConfirmed"); r.Round.StartedAt != n.revision || r.Round.ID == 0 {
			t.Errorf("%s: %+v", what, r.Round)
		}
		n.again()
		n.compared("again: "+what, "True", "Compared")
	}
}

func (m *memListEtcd) instances() string {
	var all []string
	for _, p := range m.reports.Processes {
		all = append(all, p.Instance)
	}
	slices.Sort(all)
	return strings.Join(all, " ")
}

func TestAProcessEndsInOrder(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-1", "b", saw(seen("session", "x", "", callSame)))
	n.write("demo-nodes-1", "b", stopped)
	n.write("demo-nodes-1", "b2", nil)
	r := n.compared("b2 has taken over", "True", "Compared")
	if r.Calls[0].Seen != "live" {
		t.Errorf("what b saw does not count any more: %+v", r.Calls)
	}
	if got := n.etcd.instances(); got != "a b b2" {
		t.Errorf("reports in etcd: %s", got)
	}

	// A last report that is not complete does not help.
	n.write("demo-nodes-1", "b2", func(p *nodeReport) { p.Last, p.Complete = true, false })
	n.write("demo-nodes-1", "b3", nil)
	r = n.compared("calls did not fit", "False", "CallsMissing")
	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 1, Reason: "x", EndedUpTo: r.LastMissing})
	n.must()
	n.write("demo-nodes-0", "a", nil)
	n.write("demo-nodes-1", "b3", nil)
	n.compared("a new round", "True", "Compared")

	// A node that the cluster does not have any more.
	n.write("demo-nodes-2", "z", nil)
	if r := n.compared("still there", "True", "Compared", "3 of 3 nodes"); len(r.Nodes) != 3 {
		t.Errorf("%+v", r.Nodes)
	}
	delete(n.etcd.reports.Registered, "demo-nodes-2")
	n.compared("gone without a word", "False", "CallsMissing")
	n.write("demo-nodes-2", "z", stopped)
	delete(n.etcd.reports.Registered, "demo-nodes-2")
	n.compared("gone in order", "True", "Compared", "2 of 2 nodes")

	// Reports that nobody needs are removed.
	n.create(listedAs("b", "2", "", "y"))
	n.approve(approval("x", "uid-a", "", "record-1"), approval(id2, "uid-b", "", "record-1"))
	n.must()
	if got := n.etcd.instances(); got != "a b3" {
		t.Errorf("reports in etcd: %s", got)
	}
}

// Another etcd counts its revisions from the start again.
func TestRoundInAnotherEtcd(t *testing.T) {
	n := newNodes(t)
	n.round(kvcachev1alpha1.ExpectedCallsRound{Number: 1, Reason: "x"})
	if r := n.compared("a new round", "False", "NotConfirmed"); r.Round.StartedAt != 102 {
		t.Errorf("%+v", r.Round)
	}
	n.revision = 3
	n.etcd.reports.Processes = nil
	n.again()
	if r := n.compared("another etcd", "False", "NotConfirmed"); r.Round.StartedAt != 5 {
		t.Errorf("%+v", r.Round)
	}
	n.again()
	n.compared("another etcd", "True", "Compared")
}

func TestReportsWithoutExpectedCalls(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-1", "b2", nil)
	n.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.ExpectedCalls = nil })
	n.must()
	if got := n.etcd.instances(); got != "a b2" {
		t.Errorf("reports in etcd: %s", got)
	}
	if n.condition("ExpectedCallsCompared") != nil {
		t.Error("a condition about nothing")
	}
}

func TestManyUnexpectedCalls(t *testing.T) {
	n := newNodes(t)
	n.write("demo-nodes-0", "a", func(p *nodeReport) {
		for i := range 2000 {
			p.Calls = append(p.Calls, seen("kv", fmt.Sprint(i), strings.Repeat("n", 1000), callRefused))
		}
	})
	r := n.compared("many", "False", "UnexpectedCalls", "2000 calls are not expected")
	body, _ := json.Marshal(r)
	if r.UnexpectedTotal != 2000 || len(r.Unexpected) == 0 || len(body) > 700_000 {
		t.Errorf("%d in the report, %d bytes", len(r.Unexpected), len(body))
	}
}

func TestReportsCannotBeRead(t *testing.T) {
	n := newNodes(t)
	n.etcd.reportsErr = context.DeadlineExceeded
	if _, err := n.reconcile(); err == nil {
		t.Error("no error")
	}
	if c := n.condition("ExpectedCallsCompared"); c.Reason != "NotJudged" {
		t.Errorf("%+v", c)
	}
}
