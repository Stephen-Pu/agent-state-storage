package controller

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

func accepted(result, record string, version int64, call string) *kvcachev1alpha1.AcceptedResult {
	return &kvcachev1alpha1.AcceptedResult{Result: result, RecordID: record, ListVersion: version, CallID: call}
}

// Only what is refused before anything is read or written, or let in, can be accepted,
// and only for the list that the owner has seen.
func TestWhatCanBeAccepted(t *testing.T) {
	list, calls := readCalls(t)
	for _, c := range calls {
		call := kvcachev1alpha1.ExpectedCall{API: c.API, CN: c.CN, SpiffeIDs: c.SpiffeIDs, Tenant: c.Tenant}
		var id string
		open := func(a *kvcachev1alpha1.AcceptedResult) bool {
			call.Accepted = a
			r := judgeCalls(list, "record-1", []kvcachev1alpha1.ExpectedCall{call})
			if r.ListVersion != list.Version || r.RecordID != "record-1" || len(r.Calls) != 1 || r.Calls[0].Result != c.Result {
				t.Fatalf("%+v: %+v", call, r)
			}
			id = r.Calls[0].CallID
			return r.Calls[0].Open
		}
		fine := c.Result == callSame || c.Result == callStillRefused
		if open(nil) == fine {
			t.Errorf("%+v: open %t", call, !fine)
		}
		if got, want := open(accepted(c.Result, "record-1", list.Version, id)), c.Result == callOtherData; got != want {
			t.Errorf("%+v accepted: open %t, want %t", call, got, want)
		}
		for name, a := range map[string]*kvcachev1alpha1.AcceptedResult{
			"another version": accepted(c.Result, "record-1", list.Version+1, id),
			"another record":  accepted(c.Result, "record-2", list.Version, id),
			"another result":  accepted(map[bool]string{true: callNewAccess, false: callRefused}[c.Result == callRefused], "record-1", list.Version, id),
			"another call":    accepted(c.Result, "record-1", list.Version, tenantCall{API: c.API, CN: c.CN + "2", SpiffeIDs: c.SpiffeIDs, Tenant: c.Tenant}.id()),
			"no call":         accepted(c.Result, "record-1", list.Version, ""),
		} {
			if open(a) == fine {
				t.Errorf("%+v, accepted for %s: open %t", call, name, !fine)
			}
		}
	}
}

func (l *listTest) calls(calls ...kvcachev1alpha1.ExpectedCall) {
	l.Helper()
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.ExpectedCalls = calls })
}

func (l *listTest) kept() (*kvcachev1alpha1.KVCacheCluster, *metav1.Condition) {
	l.Helper()
	var c kvcachev1alpha1.KVCacheCluster
	if err := l.cli.Get(context.Background(), client.ObjectKeyFromObject(l.cluster), &c); err != nil {
		l.Fatal(err)
	}
	return &c, meta.FindStatusCondition(c.Status.Conditions, "ExpectedCallsKept")
}

func (l *listTest) condition(typ string) *metav1.Condition {
	l.Helper()
	c, _ := l.kept()
	return meta.FindStatusCondition(c.Status.Conditions, typ)
}

func (l *listTest) report() (callReport, error) {
	l.Helper()
	var cm corev1.ConfigMap
	key := types.NamespacedName{Namespace: l.cluster.Namespace, Name: l.cluster.Name + "-expected-calls"}
	if err := l.cli.Get(context.Background(), key, &cm); err != nil {
		return callReport{}, err
	}
	if len(cm.OwnerReferences) != 1 || cm.OwnerReferences[0].Name != l.cluster.Name {
		l.Errorf("owned by %+v", cm.OwnerReferences)
	}
	var r callReport
	return r, json.Unmarshal([]byte(cm.Data["report.json"]), &r)
}

func (l *listTest) says(when string, status metav1.ConditionStatus, reason string, version int64, results string, parts ...string) {
	l.Helper()
	l.must()
	_, c := l.kept()
	if c == nil || c.Status != status || c.Reason != reason {
		l.Fatalf("%s: %+v, want %s %s", when, c, status, reason)
	}
	for _, p := range parts {
		if !strings.Contains(c.Message, p) {
			l.Errorf("%s: %q does not say %q", when, c.Message, p)
		}
	}
	r, err := l.report()
	var got []string
	for _, x := range r.Calls {
		got = append(got, x.Result)
	}
	if err != nil || r.ListVersion != version || r.RecordID != "record-1" || strings.Join(got, " ") != results {
		l.Errorf("%s: report %+v %v, want %q for version %d", when, r, err, results, version)
	}
}

func TestExpectedCalls(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "x", "x"))
	l.must()
	if _, c := l.kept(); c != nil {
		t.Errorf("without calls: %+v", c)
	}
	if _, err := l.report(); !apierrors.IsNotFound(err) {
		t.Errorf("without calls: a report, %v", err)
	}

	session := kvcachev1alpha1.ExpectedCall{API: "session", CN: "x"}
	other := kvcachev1alpha1.ExpectedCall{API: "kv", CN: "x", Tenant: "elsewhere"}
	l.calls(session)
	l.says("the same", "True", "Kept", 1, "same", "1 call", "version 1", "worked out")
	version := func(l *listTest) string {
		var cm corev1.ConfigMap
		if err := l.cli.Get(context.Background(), types.NamespacedName{Namespace: "kvcache", Name: "demo-expected-calls"}, &cm); err != nil {
			l.Fatal(err)
		}
		return cm.ResourceVersion
	}
	before, _ := l.kept()
	report := version(l)
	l.must()
	if after, _ := l.kept(); after.ResourceVersion != before.ResourceVersion {
		t.Error("an unchanged status is written again")
	}
	if version(l) != report {
		t.Error("an unchanged report is written again")
	}

	l.calls(session, other)
	l.says("one is refused", "False", "CallsChange", 1, "same refused",
		`1 of 2 calls`, `kv, CN "x", tenant "elsewhere": refused`, "demo-expected-calls")
	r, err := l.report()
	if err != nil || len(r.Calls[1].CallID) != 16 || r.Calls[1].CallID == r.Calls[0].CallID {
		t.Fatalf("%+v %v", r.Calls, err)
	}
	other.Accepted = accepted(callRefused, "record-1", 1, r.Calls[1].CallID)
	l.calls(session, other)
	l.says("accepted", "True", "Kept", 1, "same refused", "1 accepted")

	// Whoever changes the entry has to look again, although the result is the same.
	changed := other
	changed.CN = "somebody"
	l.calls(session, changed)
	l.says("another call in its place", "False", "CallsChange", 1, "same refused", `CN "somebody"`)
	l.calls(session, other)
	l.says("the one that was accepted", "True", "Kept", 1, "same refused", "1 accepted")

	l.create(listedAs("b", "2", "", "y"))
	l.approve(approval("x", "uid-a", "", "record-1"), approval(id2, "uid-b", "", "record-1"))
	l.says("another list", "False", "CallsChange", 2, "same refused", `tenant "elsewhere": refused`)

	l.let("y@uid-b")
	l.says("the identity is withdrawn", "False", "CallsChange", 3, "refused refused", `2 of 2 calls`, `session, CN "x": refused`)

	// The list is not known: neither is what would happen. The old report says which
	// version it is about.
	l.etcd.err = errors.New("etcd is away")
	if _, err := l.reconcile(); err != nil {
		t.Fatal(err)
	}
	if _, c := l.kept(); c == nil || c.Status != "False" || c.Reason != "NotJudged" || !strings.Contains(c.Message, "etcd is away") {
		t.Errorf("no list: %+v", c)
	}
	l.etcd.err = nil

	l.calls()
	l.must()
	if _, c := l.kept(); c != nil {
		t.Errorf("no calls any more: %+v", c)
	}
	if _, err := l.report(); !apierrors.IsNotFound(err) {
		t.Errorf("no calls any more: a report, %v", err)
	}
}

// Names come from users. The message has a limited size, and the report has all.
func TestManyExpectedCalls(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "x", "x"))
	var calls []kvcachev1alpha1.ExpectedCall
	for i := 0; i < 500; i++ {
		calls = append(calls, kvcachev1alpha1.ExpectedCall{API: "session", CN: strings.Repeat("n\n", 500), SpiffeIDs: []string{"spiffe://d/x"}})
	}
	l.calls(calls...)
	l.says("many", "False", "CallsChange", 1, strings.TrimSpace(strings.Repeat("refused ", 500)), "500 of 500 calls", "and 497 more")
	if _, c := l.kept(); len(c.Message) > 4096 || strings.Contains(c.Message, "\n") {
		t.Errorf("%d bytes: %.300q", len(c.Message), c.Message)
	}
}

func TestReportThatTheAPIServerRefuses(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "x", "x"))
	refuse, no := true, errors.New("no room")
	l.r.Client = interceptor.NewClient(l.cli.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if refuse && o.GetName() == "demo-expected-calls" {
				return no
			}
			return c.Create(ctx, o, opts...)
		},
		Update: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.UpdateOption) error {
			if refuse && o.GetName() == "demo-expected-calls" {
				return no
			}
			return c.Update(ctx, o, opts...)
		}})
	for _, tenant := range []string{"", "x"} { // a new report, and a change of one
		l.calls(kvcachev1alpha1.ExpectedCall{API: "session", CN: "x", Tenant: tenant})
		refuse = true
		if _, err := l.reconcile(); !errors.Is(err, no) {
			t.Errorf("%v", err)
		}
		for _, typ := range []string{"ExpectedCallsKept", "ExpectedCallsCompared"} {
			if c := l.condition(typ); c == nil || c.Status != "False" || c.Reason != "NotJudged" {
				t.Errorf("%s: %+v", typ, c)
			}
		}
		refuse = false
		l.says("now it is there", "True", "Kept", 1, "same")
	}
}

func TestReportThatCannotBeWritten(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "x", "x"))
	l.must() // makes the record, which the approvals name
	l.create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "kvcache", Name: "demo-expected-calls"}})
	l.create(listedAs("b", "2", "", "y"))
	l.approve(approval(id2, "uid-b", "", "record-1"))
	l.calls(kvcachev1alpha1.ExpectedCall{API: "session", CN: "x"})
	if _, err := l.reconcile(); err == nil || !strings.Contains(err.Error(), "belongs to somebody else") {
		t.Errorf("%v", err)
	}
	if _, c := l.kept(); c == nil || c.Status != "False" || c.Reason != "NotJudged" {
		t.Errorf("%+v", c)
	}
	l.holds("the list is written all the same", id1+"=x[x] "+id2+"="+id2+"[y]", 2)
}
