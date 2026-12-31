package controller

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

func seconds(n int32) *int32 { return &n }

// asking has processes and their questions, like "p1=q1".
func asking(all ...string) (a askingNodes) {
	for _, one := range all {
		id, question, _ := strings.Cut(one, "=")
		a.Processes = append(a.Processes, askingProcess{id: id, Question: question})
	}
	return a
}

// newAgedListTest has a limit of a minute, and one process that asks "q1".
func newAgedListTest(t *testing.T, objects ...client.Object) *listTest {
	l := newListTest(t, objects...)
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantListMaxAgeSeconds = seconds(60) })
	l.etcd.asked = asking("p1=q1")
	return l
}

// passes reconciles once, and expects to be called again in time for the next question.
func (l *listTest) passes() {
	l.Helper()
	if res, err := l.reconcile(); err != nil || res != (ctrl.Result{RequeueAfter: 5 * time.Second}) {
		l.Fatalf("%+v, %v", res, err)
	}
}

func (l *listTest) answered(when, want string) {
	l.Helper()
	if l.etcd.answers != want {
		l.Errorf("%s: the answers are %q, want %q", when, l.etcd.answers, want)
	}
}

const answersTo1 = `{"schema_version":1,"version":1,"answers":{"p1":"q1"}}`

func TestANodeHearsThatItsListIsTheCurrentOne(t *testing.T) {
	l := newAgedListTest(t, listedAs("a", "1", "acme", "x"))
	alone := 0 // times that a list was there without its answer
	l.etcd.got = func() {
		if l.etcd.body != "" && l.etcd.answers == "" {
			alone++
		}
	}
	l.passes()
	l.answered("first", answersTo1)
	l.passes()
	if l.holds("again", id1+"=acme[x]", 1); alone > 0 {
		t.Error("the list was there before the answer")
	}

	wrote := 0
	l.etcd.put = func() error { wrote++; return nil }
	l.passes()
	if wrote > 0 {
		t.Error("written again without a new question")
	}
	l.etcd.asked = asking("p1=q2", "p2=q1")
	l.passes()
	l.answered("another question", `{"schema_version":1,"version":1,"answers":{"p1":"q2","p2":"q1"}}`)
	if len(l.etcd.puts) != 1 {
		t.Errorf("the list was written again: %q", l.etcd.puts)
	}
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	l.passes()
	l.answered("another list", `{"schema_version":1,"version":2,"answers":{"p1":"q2","p2":"q1"}}`)
	l.etcd.asked = askingNodes{} // the processes have ended
	l.passes()
	l.answered("nobody asks", `{"schema_version":1,"version":2,"answers":{"p1":"q2","p2":"q1"}}`)
}

// The record has version 2, etcd has not heard of it, and since then b is withdrawn.
// Version 2 gets to etcd as every version does. But it is not the current one any more,
// and a node that got an answer with it would let b in for the whole time once more.
func TestAListThatIsOnlyBroughtUpToDateGetsNoAnswer(t *testing.T) {
	l := newAgedListTest(t, listedAs("a", "1", "acme", "x"))
	l.passes()
	away := errors.New("etcd is away")
	l.etcd.put = func() error { return away }
	b := listedAs("b", "2", "", "y")
	if err := l.cli.Create(context.Background(), b); err != nil {
		t.Fatal(err)
	}
	l.approve(approval("acme", "uid-a", "", "record-1"), approval(id2, "uid-b", "", "record-1"))
	if _, err := l.reconcile(); err != nil {
		t.Fatal(err)
	}
	if v := listOf(l.record().Data[tenantListKey]).Version; v != 2 || listOf(l.etcd.body).Version != 1 {
		t.Fatalf("the record has version %d, etcd %s", v, l.etcd.body)
	}

	if err := l.cli.Delete(context.Background(), l.get("b")); err != nil {
		t.Fatal(err)
	}
	l.etcd.asked = asking("p1=q9")
	wrote := 0
	l.etcd.put = func() error { // the operator ends after version 2
		if wrote++; wrote > 1 {
			return away
		}
		return nil
	}
	if _, err := l.reconcile(); err != nil {
		t.Fatal(err)
	}
	if v := listOf(l.etcd.body).Version; v != 2 || wrote != 2 {
		t.Fatalf("version %d after %d writes", v, wrote)
	}
	l.answered("version 2", answersTo1)

	l.etcd.put = nil
	l.passes()
	l.answered("version 3", `{"schema_version":1,"version":3,"answers":{"p1":"q9"}}`)
}

// An answer says that the list was the current one after the question. So everything
// that the list is made of has to be read after the questions.
func TestTheQuestionsAreReadFirst(t *testing.T) {
	const withdrawn = "an approval is withdrawn"
	for name, change := range map[string]func(l *listTest){
		"a tenant is deleted": func(l *listTest) {
			if err := l.cli.Delete(context.Background(), l.get("a")); err != nil {
				l.Fatal(err)
			}
		},
		withdrawn: func(l *listTest) { l.let("y@uid-b") },
	} {
		l := newAgedListTest(t, listedAs("a", "1", "acme", "x"), listedAs("b", "2", "", "y"))
		l.passes()
		l.etcd.asked = asking("p1=q2")
		l.etcd.asks = func() {
			l.etcd.asks = nil
			change(l)
			l.etcd.asked = asking("p1=q3") // comes too late for this list
		}
		// With another spec it starts again: the cluster may have another etcd now.
		if _, err := l.reconcile(); errors.Is(err, errTenantListChanged) != (name == withdrawn) || (err != nil && name != withdrawn) {
			t.Fatal(name, err)
		} else if err == nil {
			l.answered(name, `{"schema_version":1,"version":2,"answers":{"p1":"q2"}}`)
		}
		l.passes()
		l.answered(name+", next", `{"schema_version":1,"version":2,"answers":{"p1":"q3"}}`)
		if got := show(listOf(l.etcd.body)); strings.Contains(got, "[x]") {
			t.Errorf("%s: still listed: %s", name, got)
		}
	}
}

// What cannot be read completely says nothing about what is current.
func TestNoAnswerWithoutAllThatTheListIsMadeOf(t *testing.T) {
	l := newAgedListTest(t, listedAs("a", "1", "acme", "x"))
	l.passes()
	l.etcd.asked = asking("p1=q2")
	away := errors.New("the API server is away")
	good := l.r.Client
	for _, what := range []string{"cluster", "tenants", "record", "questions"} {
		reads := 0 // of the cluster: the second one is the one that counts
		l.r.Client = interceptor.NewClient(good.(client.WithWatch), interceptor.Funcs{
			Get: func(ctx context.Context, c client.WithWatch, k client.ObjectKey, o client.Object, opts ...client.GetOption) error {
				switch o.(type) {
				case *kvcachev1alpha1.KVCacheCluster:
					if reads++; what == "cluster" && reads > 1 {
						return away
					}
				case *corev1.ConfigMap:
					if what == "record" {
						return away
					}
				}
				return c.Get(ctx, k, o, opts...)
			},
			List: func(ctx context.Context, c client.WithWatch, o client.ObjectList, opts ...client.ListOption) error {
				if what == "tenants" {
					return away
				}
				return c.List(ctx, o, opts...)
			}})
		l.etcd.askedErr = map[string]error{"questions": away}[what]
		if res, err := l.reconcile(); err == nil && (res.RequeueAfter <= 0 || res.RequeueAfter > 5*time.Second) {
			t.Errorf("%s: %+v: not again in time", what, res)
		}
		l.answered(what, answersTo1)
	}
	l.r.Client, l.etcd.askedErr = good, nil
	l.passes()
	l.answered("all there", `{"schema_version":1,"version":1,"answers":{"p1":"q2"}}`)
}

func TestWithoutALimitNobodyIsAnswered(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.etcd.asked = asking("p1=q1")
	l.etcd.asks = func() { t.Error("read") }
	l.must()
	l.answered("no limit", "")
}

func TestHowOftenTheQuestionsAreRead(t *testing.T) {
	for limit, want := range map[int32]time.Duration{10: time.Second, 60: 5 * time.Second, 600: 10 * time.Second, 86400: 10 * time.Second} {
		if got := questionsReadTime(limit); got != want {
			t.Errorf("%d s: every %v, want %v", limit, got, want)
		}
	}
}

func TestTheNodesKnowTheLimit(t *testing.T) {
	for _, x := range []struct {
		limit      *int32
		onlyListed bool
		want       string
	}{{nil, false, ""}, {seconds(90), false, "90"}, {nil, true, "900"}, {seconds(90), true, "90"}} {
		c := sampleCluster()
		c.Spec.TenantListMaxAgeSeconds = x.limit
		sts := ownedBy(c, DesiredStatefulSet(c, true, false))
		if x.onlyListed {
			setOnlyListed(sts)
		}
		var got []string
		for _, e := range sts.Spec.Template.Spec.Containers[0].Env {
			if e.Name == "KVCACHE_TENANT_LIST_MAX_AGE_SECONDS" {
				got = append(got, e.Value)
			}
		}
		if strings.Join(got, ",") != x.want {
			t.Errorf("limit %v, only listed %v: %q, want %q", x.limit, x.onlyListed, got, x.want)
		}
	}
}
