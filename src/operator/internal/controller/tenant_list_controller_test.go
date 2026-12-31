// How the list of tenants gets from the KVCacheTenants to the record and to etcd.
package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/rest"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	metricsserver "sigs.k8s.io/controller-runtime/pkg/metrics/server"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// memListEtcd is the key of the list in an etcd. `got` runs after a read.
type memListEtcd struct {
	body string
	rev  int64
	puts []string // what was written, as show writes it, with its version
	err  error
	got  func()
}

func (m *memListEtcd) Open(context.Context, *kvcachev1alpha1.KVCacheCluster) (TenantListKey, error) {
	return m, m.err
}
func (m *memListEtcd) Close() error { return nil }
func (m *memListEtcd) Get(context.Context) (string, int64, error) {
	body, rev := m.body, m.rev
	if m.got != nil {
		m.got()
	}
	return body, rev, nil
}
func (m *memListEtcd) Put(_ context.Context, body string, rev int64) (int64, error) {
	if rev != m.rev {
		return 0, errTenantListChanged
	}
	m.body, m.rev = body, m.rev+1
	m.puts = append(m.puts, show(listOf(body)))
	return m.rev, nil
}

func listOf(body string) tenantList {
	var l tenantList
	_ = json.Unmarshal([]byte(body), &l)
	return l
}

type listTest struct {
	*testing.T
	r       *TenantListReconciler
	cli     client.Client
	etcd    *memListEtcd
	cluster *kvcachev1alpha1.KVCacheCluster
}

func newListTest(t *testing.T, tenants ...client.Object) *listTest {
	c := sampleCluster()
	_, cli := newTenantReconciler(t, append(tenants, c)...)
	etcd := &memListEtcd{}
	return &listTest{t, &TenantListReconciler{Client: cli, Etcd: etcd}, cli, etcd, c}
}

func (l *listTest) reconcile() (ctrl.Result, error) {
	return l.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(l.cluster)})
}

func (l *listTest) must() {
	l.Helper()
	if res, err := l.reconcile(); err != nil || !res.IsZero() {
		l.Fatalf("%+v, %v", res, err)
	}
}

func (l *listTest) record() *corev1.ConfigMap {
	l.Helper()
	var cm corev1.ConfigMap
	if err := l.cli.Get(context.Background(), types.NamespacedName{Namespace: l.cluster.Namespace,
		Name: l.cluster.Name + "-tenants"}, &cm); err != nil {
		if apierrors.IsNotFound(err) {
			return nil
		}
		l.Fatal(err)
	}
	return &cm
}

// holds checks that the record and etcd both have this list.
func (l *listTest) holds(when, want string, version int64) {
	l.Helper()
	got := listOf(l.etcd.body)
	if show(got) != want || got.Version != version || got.SchemaVersion != 2 || got.Namespace != l.cluster.Namespace {
		l.Errorf("%s: etcd has %q, %+v; want %q, version %d", when, show(got), got, want, version)
	}
	if cm := l.record(); cm == nil || cm.Data[tenantListKey] != l.etcd.body {
		l.Errorf("%s: the record is %+v\netcd has %s", when, cm, l.etcd.body)
	}
}

func (l *listTest) get(name string) *kvcachev1alpha1.KVCacheTenant {
	l.Helper()
	var got kvcachev1alpha1.KVCacheTenant
	if err := l.cli.Get(context.Background(), types.NamespacedName{Namespace: l.cluster.Namespace, Name: name}, &got); err != nil {
		l.Fatal(err)
	}
	return &got
}

// The API server counts the generation; the fake client leaves it to the test.
func (l *listTest) edit(name string, change func(*kvcachev1alpha1.KVCacheTenantSpec)) {
	l.Helper()
	got := l.get(name)
	got.Generation++
	change(&got.Spec)
	if err := l.cli.Update(context.Background(), got); err != nil {
		l.Fatal(err)
	}
}

func (l *listTest) expect(when, name, typ string, status metav1.ConditionStatus, generation int64, message string) {
	l.Helper()
	c := getCondition(l.T, l.cli, name, l.cluster.Namespace, typ)
	if c == nil || c.Status != status || c.ObservedGeneration != generation || !strings.Contains(c.Message, message) {
		l.Errorf("%s: %s: want %s=%s of generation %d with %q, got %+v", when, name, typ, status, generation, message, c)
	}
}

func listedAs(name, id, data string, cns ...string) *kvcachev1alpha1.KVCacheTenant {
	t := sampleTenant(name, sampleCluster().Name)
	t.UID, t.Generation = types.UID("uid-"+name), 1
	t.Spec.TenantID, t.Spec.DataName = strings.Repeat(id, 32), data
	for _, cn := range cns {
		t.Spec.AllowedIdentities = append(t.Spec.AllowedIdentities, kvcachev1alpha1.TenantIdentity{CN: cn})
	}
	return t
}

var id1, id2 = strings.Repeat("1", 32), strings.Repeat("2", 32)

// Nodes must be able to tell "nobody is listed" from "there is no list".
func TestAClusterWithoutTenantsHasAnEmptyList(t *testing.T) {
	elsewhere, other := listedAs("a", "1", "", "x"), listedAs("b", "1", "", "x")
	elsewhere.Namespace, other.Spec.ClusterRef = "elsewhere", "other"
	l := newListTest(t, elsewhere, other)
	l.must()
	l.holds("no tenants", "", 1)
	// The volumes with the sessions stay when the cluster is deleted. So does this.
	if cm := l.record(); len(cm.OwnerReferences) != 0 {
		t.Errorf("owned by %+v", cm.OwnerReferences)
	}
}

func TestTenantListFollowsTheTenants(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"), listedAs("b", "2", "", "y", "x"))
	l.must()
	l.holds("both at once", id1+"=acme[] "+id2+"="+id2+"[y]", 1)
	l.expect("both at once", "a", "DataBound", "True", 1, `"acme"`)
	l.expect("both at once", "a", "IdentitiesPublished", "False", 1, `0 of 1 identities; left out: CN "x" is also claimed`)
	l.expect("both at once", "b", "IdentitiesPublished", "False", 1, `1 of 2 identities`)

	// So that a new transition time would be seen.
	aged := l.get("b")
	for i := range aged.Status.Conditions {
		aged.Status.Conditions[i].LastTransitionTime = metav1.NewTime(time.Now().Add(-time.Hour).Truncate(time.Second))
	}
	if err := l.cli.Status().Update(context.Background(), aged); err != nil {
		t.Fatal(err)
	}
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = s.AllowedIdentities[:1] })
	l.must()
	l.holds("b gives up x", id1+"=acme[x] "+id2+"="+id2+"[y]", 2)
	l.expect("b gives up x", "a", "IdentitiesPublished", "True", 1, "1 identities")
	l.expect("b gives up x", "b", "IdentitiesPublished", "True", 2, "1 identities")
	l.expect("b gives up x", "b", "DataBound", "True", 2, id2)
	bound := getCondition(t, l.cli, "b", l.cluster.Namespace, "DataBound")
	if time.Since(bound.LastTransitionTime.Time) < time.Minute {
		t.Error("the status did not change, but its transition time did")
	}

	// Nothing new: no write.
	version, puts, cm := l.get("a").ResourceVersion, len(l.etcd.puts), l.record().ResourceVersion
	l.must()
	if l.get("a").ResourceVersion != version || len(l.etcd.puts) != puts || l.record().ResourceVersion != cm {
		t.Error("written again without a change")
	}

	// A spec that is refused is not published: what is on the list is still generation 1.
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.TenantID, s.AllowedIdentities = "no", nil })
	l.must()
	l.holds("refused", id1+"=acme[x] "+id2+"="+id2+"[y]", 2)
	l.expect("refused", "a", "IdentitiesPublished", "True", 1, "")

	// Deleted: nothing but its data is left, and the next one has to say that it is meant.
	if err := l.cli.Delete(context.Background(), l.get("a")); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("deleted", id2+"="+id2+"[y] | acme<-uid-a", 3)
	again := listedAs("a", "1", "acme", "x")
	again.UID = "uid-a2"
	if err := l.cli.Create(context.Background(), again); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("made again", id2+"="+id2+"[y] | acme<-uid-a", 3)
	l.expect("made again", "a", "DataBound", "False", 1, "spec.takeoverDataFrom: uid-a")
	l.expect("made again", "a", "IdentitiesPublished", "False", 1, "DataBound")
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.TakeoverDataFrom = "uid-a" })
	l.must()
	l.holds("taken over", id1+"=acme[x] "+id2+"="+id2+"[y]", 4)
}

// The deletion of a tenant takes a while if somebody holds it back.
func TestATenantThatIsBeingDeletedIsNotListed(t *testing.T) {
	a := listedAs("a", "1", "acme", "x")
	a.Finalizers = []string{"example.org/wait"}
	l := newListTest(t, a)
	l.must()
	if err := l.cli.Delete(context.Background(), l.get("a")); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("being deleted", "| acme<-uid-a", 2)
}

func TestTenantListWhileEtcdIsAway(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.etcd.err = errors.New("etcd is away")
	res, err := l.reconcile()
	if err != nil || res.RequeueAfter == 0 {
		t.Errorf("%+v, %v", res, err)
	}
	l.expect("away", "a", "IdentitiesPublished", "False", 1, "etcd is away")
	l.etcd.err = nil
	l.must()
	l.holds("back", id1+"=acme[x]", 1)
	l.expect("back", "a", "IdentitiesPublished", "True", 1, "")
	l.etcd.err = errors.New("etcd is away")
	if _, err := l.reconcile(); err != nil {
		t.Error(err)
	}
	l.expect("away again", "a", "IdentitiesPublished", "False", 1, "etcd is away")
	l.expect("away again", "a", "DataBound", "True", 1, "acme") // that did not change
	l.etcd.err = nil

	// Access control replaces etcd by an empty one.
	*l.etcd = memListEtcd{}
	l.must()
	l.holds("a new etcd", id1+"=acme[x]", 1)
}

func TestTheRecordOfTheListCanBeLost(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.must()
	first := l.record()
	if err := l.cli.Delete(context.Background(), l.get("a")); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("deleted", "| acme<-uid-a", 2)

	if err := l.cli.Delete(context.Background(), l.record()); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("the record is gone", "| acme<-uid-a", 2)

	// Somebody restores an old one.
	old := l.record()
	old.Data = first.Data
	if err := l.cli.Update(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("the record is old", "| acme<-uid-a", 2)
}

// It is better to change nothing than to give data to somebody.
func TestTenantListThatCannotBeUsed(t *testing.T) {
	for name, body := range map[string]string{"broken": "{", "newer": `{"schema_version":3,"version":9}`, "empty": ""} {
		l := newListTest(t, listedAs("a", "1", "acme", "x"))
		if err := l.cli.Create(context.Background(), &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Namespace: l.cluster.Namespace, Name: l.cluster.Name + "-tenants"},
			Data:       map[string]string{tenantListKey: body}}); err != nil {
			t.Fatal(err)
		}
		if res, err := l.reconcile(); err != nil || res.RequeueAfter == 0 {
			t.Errorf("%s: %+v, %v", name, res, err)
		}
		l.expect(name, "a", "IdentitiesPublished", "False", 1, "demo-tenants")
		if l.etcd.body != "" || l.record().Data[tenantListKey] != body {
			t.Errorf("%s: etcd %q, record %v", name, l.etcd.body, l.record().Data)
		}
	}

	// Two clusters with one name share an external etcd.
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	theirs, _ := json.Marshal(tenantList{SchemaVersion: 2, Namespace: "elsewhere", Version: 1})
	l.etcd.body, l.etcd.rev = string(theirs), 7
	if res, err := l.reconcile(); err != nil || res.RequeueAfter == 0 {
		t.Errorf("%+v, %v", res, err)
	}
	l.expect("shared", "a", "IdentitiesPublished", "False", 1, `namespace "elsewhere"`)
	if l.etcd.body != string(theirs) || l.record() != nil {
		t.Errorf("etcd %q, record %v", l.etcd.body, l.record())
	}
}

// Two operators can run at the same time.
func TestTheSlowerOperatorWritesNothing(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.must()
	named := func(data string) func(*kvcachev1alpha1.KVCacheTenantSpec) {
		return func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = data }
	}

	// The other one is through, with a newer spec, while this one looks at etcd.
	l.edit("a", named("old"))
	l.etcd.got = func() { l.etcd.got = nil; l.edit("a", named("beta")); l.must() }
	if _, err := l.reconcile(); !apierrors.IsConflict(err) {
		t.Errorf("%v", err)
	}
	l.holds("the faster one", id1+"=beta[x] | acme<-uid-a", 2)
	l.must()
	l.holds("again", id1+"=beta[x] | acme<-uid-a", 2)

	// Only etcd is newer.
	l.edit("a", named("gamma"))
	l.etcd.got = func() { l.etcd.got = nil; l.etcd.rev++ }
	if _, err := l.reconcile(); !errors.Is(err, errTenantListChanged) {
		t.Errorf("%v", err)
	}
}

// No version may be left out: the one in between says that an identity is taken away.
func TestAVersionThatDidNotReachEtcdIsWrittenFirst(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "", "x"), listedAs("b", "2", "", "y"))
	l.must()
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) {
		s.AllowedIdentities = append(s.AllowedIdentities, kvcachev1alpha1.TenantIdentity{CN: "x"})
	})
	l.etcd.puts = nil
	l.etcd.got = func() { l.etcd.got = nil; l.etcd.rev++ } // the write to etcd fails
	if _, err := l.reconcile(); err == nil {
		t.Fatal("no error")
	}
	if v := listOf(l.record().Data[tenantListKey]).Version; v != 2 || len(l.etcd.puts) != 0 {
		t.Fatalf("version %d, etcd got %q", v, l.etcd.puts)
	}
	l.must()
	one, two := id1+"="+id1+"[] "+id2+"="+id2, []string{}
	if two = append(two, one+"[y]", one+"[x y]"); !reflect.DeepEqual(l.etcd.puts, two) {
		t.Errorf("etcd got %q, want %q", l.etcd.puts, two)
	}
}

// No number stands for two lists, or nodes would count them together.
func TestAVersionIsNotUsedTwice(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "", "x"))
	l.must()
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities[0].CN = "y" })
	l.etcd.got = func() { l.etcd.got = nil; l.etcd.rev++ } // the write to etcd fails
	if _, err := l.reconcile(); err == nil {
		t.Fatal("no error")
	}
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities[0].CN = "x" })
	l.must()
	l.holds("back to the first one", id1+"="+id1+"[x]", 3)
}

// staleTenants is a cache that has not heard of anything yet.
type staleTenants struct{ client.Client }

func (s staleTenants) List(ctx context.Context, list client.ObjectList, opts ...client.ListOption) error {
	return nil
}

func TestTenantListDoesNotTrustTheCache(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.r.Client, l.r.APIReader = staleTenants{l.cli}, l.cli
	l.must()
	l.holds("fresh", id1+"=acme[x]", 1)
}

func TestTenantListOfAClusterThatIsGone(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	if err := l.cli.Delete(context.Background(), l.cluster); err != nil {
		t.Fatal(err)
	}
	l.must()
	if l.record() != nil || l.etcd.body != "" {
		t.Error("written")
	}
}

func TestATenantWakesItsCluster(t *testing.T) {
	got := clusterOfTenant(context.Background(), listedAs("a", "1", ""))
	want := []ctrl.Request{{NamespacedName: types.NamespacedName{Namespace: "kvcache", Name: sampleCluster().Name}}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("%v", got)
	}
}

// The node parses the same file in its test: what the operator writes is what it reads.
func TestTenantListIsWrittenAsTheNodeReadsIt(t *testing.T) {
	a := listedAs("a", "1", "acme", "both", "x")
	a.Spec.AllowedIdentities[0].SpiffeID, a.Spec.AllowedIdentities[0].Kind = "spiffe://example.org/tenant/acme", "admin"
	b := listedAs("b", "2", "", "y")
	l := newListTest(t, a, b, listedAs("c", "3", "old"))
	l.must()
	if err := l.cli.Delete(context.Background(), l.get("c")); err != nil {
		t.Fatal(err)
	}
	l.must()
	var got bytes.Buffer
	if err := json.Indent(&got, []byte(l.etcd.body), "", "  "); err != nil {
		t.Fatal(err)
	}
	want, err := os.ReadFile("testdata/tenant_list.json")
	if err != nil || strings.TrimSpace(string(want)) != got.String() {
		t.Errorf("%v\n%s", err, got.String())
	}
}

// Both controllers watch tenants and clusters, in one manager.
func TestControllersOfTenantsCanBeSetUp(t *testing.T) {
	scheme := newScheme(t)
	mgr, err := ctrl.NewManager(&rest.Config{Host: "127.0.0.1:1"}, ctrl.Options{Scheme: scheme,
		Metrics: metricsserver.Options{BindAddress: "0"},
		MapperProvider: func(*rest.Config, *http.Client) (meta.RESTMapper, error) {
			m := meta.NewDefaultRESTMapper(scheme.PrioritizedVersionsAllGroups())
			for kind := range scheme.AllKnownTypes() {
				m.Add(kind, meta.RESTScopeNamespace)
			}
			return m, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join((&KVCacheTenantReconciler{Client: mgr.GetClient()}).SetupWithManager(mgr),
		(&TenantListReconciler{Client: mgr.GetClient(), APIReader: mgr.GetAPIReader()}).SetupWithManager(mgr)); err != nil {
		t.Error(err)
	}
}
