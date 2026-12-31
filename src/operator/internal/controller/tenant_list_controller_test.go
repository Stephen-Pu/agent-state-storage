// How the list of tenants gets from the KVCacheTenants to the record and to etcd.
package controller

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"os"
	"reflect"
	"slices"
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
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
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

	// What the nodes ask, and what they were answered. `asks` runs after the questions
	// are read, `put` before a write.
	asked    askingNodes
	askedErr error
	answers  string
	asks     func()
	put      func() error

	reports    nodeReports
	reportsErr error
}

func (m *memListEtcd) Reports(context.Context) (nodeReports, error) {
	r := m.reports
	r.Processes = slices.Clone(r.Processes)
	return r, m.reportsErr
}
func (m *memListEtcd) DeleteReports(_ context.Context, keys []string) error {
	m.reports.Processes = slices.DeleteFunc(m.reports.Processes, func(p nodeReport) bool { return slices.Contains(keys, p.key) })
	return nil
}

func (m *memListEtcd) Open(context.Context, *kvcachev1alpha1.KVCacheCluster) (TenantListKey, error) {
	return m, m.err
}
func (m *memListEtcd) Close() error { return nil }
func (m *memListEtcd) Get(context.Context) (publishedKeys, error) {
	live := publishedKeys{m.body, m.answers, m.rev}
	if m.got != nil {
		m.got()
	}
	return live, nil
}
func (m *memListEtcd) Questions(context.Context) (askingNodes, error) {
	asked := m.asked
	if m.asks != nil {
		m.asks()
	}
	return asked, m.askedErr
}
func (m *memListEtcd) Put(_ context.Context, live publishedKeys, list, answers string) (publishedKeys, error) {
	if m.put != nil {
		if err := m.put(); err != nil {
			return live, err
		}
	}
	if live.revision != m.rev {
		return live, errTenantListChanged
	}
	if list != m.body {
		m.body, m.rev = list, m.rev+1
		m.puts = append(m.puts, show(listOf(list)))
	}
	if answers != "" {
		m.answers = answers
	}
	return publishedKeys{m.body, m.answers, m.rev}, nil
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

// newListTest approves what the tenants ask for. The names x and y are approved for
// everybody, because most of the tests are not about that.
func newListTest(t *testing.T, objects ...client.Object) *listTest {
	c := sampleCluster()
	c.Spec.TenantData = &kvcachev1alpha1.TenantDataSpec{}
	for _, o := range objects {
		if x, ok := o.(*kvcachev1alpha1.KVCacheTenant); ok {
			data := x.Spec.DataName
			if data == "" {
				data = x.Spec.TenantID
			}
			c.Spec.TenantData.Approvals = append(c.Spec.TenantData.Approvals, approval(data, x.UID, "", "record-1"))
			for _, i := range x.Spec.AllowedIdentities {
				c.Spec.TenantIdentities = append(c.Spec.TenantIdentities,
					kvcachev1alpha1.TenantIdentityApproval{TenantUID: x.UID, TenantIdentity: i})
			}
		}
	}
	c.Spec.TenantIdentities = append(c.Spec.TenantIdentities,
		tenantRules{}.letting("x@uid-a y@uid-a x@uid-b y@uid-b x@uid-a2").identities...)
	_, cli := newTenantReconciler(t, append(objects, c)...)
	cli = withUIDs(cli)
	etcd := &memListEtcd{}
	return &listTest{t, &TenantListReconciler{Client: cli, Etcd: etcd}, cli, etcd, c}
}

// withUIDs gives every new ConfigMap a UID, as the API server does: record-1, record-2 ...
func withUIDs(cli client.Client) client.Client {
	made := 0
	return interceptor.NewClient(cli.(client.WithWatch), interceptor.Funcs{
		Create: func(ctx context.Context, c client.WithWatch, o client.Object, opts ...client.CreateOption) error {
			if cm, ok := o.(*corev1.ConfigMap); ok {
				made++
				cm.UID = types.UID(fmt.Sprint("record-", made))
			}
			return c.Create(ctx, o, opts...)
		}})
}

func approval(data string, who, from types.UID, record string) kvcachev1alpha1.TenantDataApproval {
	return kvcachev1alpha1.TenantDataApproval{DataName: data, TenantUID: who, FromTenantUID: from, RecordID: record}
}

func (l *listTest) editCluster(change func(*kvcachev1alpha1.KVCacheClusterSpec)) {
	l.Helper()
	var c kvcachev1alpha1.KVCacheCluster
	if err := l.cli.Get(context.Background(), client.ObjectKeyFromObject(l.cluster), &c); err != nil {
		l.Fatal(err)
	}
	change(&c.Spec)
	if err := l.cli.Update(context.Background(), &c); err != nil {
		l.Fatal(err)
	}
}

// approve replaces the approvals of data.
func (l *listTest) approve(a ...kvcachev1alpha1.TenantDataApproval) {
	l.Helper()
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.TenantData = &kvcachev1alpha1.TenantDataSpec{Approvals: a}
	})
}

// let replaces the approvals of identities. They are written like "x@uid-a".
func (l *listTest) let(identities string) {
	l.Helper()
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.TenantIdentities = tenantRules{}.letting(identities).identities
	})
}

func (l *listTest) reconcile() (ctrl.Result, error) {
	return l.r.Reconcile(context.Background(), ctrl.Request{NamespacedName: client.ObjectKeyFromObject(l.cluster)})
}

func (l *listTest) must() {
	l.Helper()
	res, err := l.reconcile()
	if err == nil && res.RequeueAfter == roundStartTime { // the nodes have not been told yet
		res, err = l.reconcile()
	}
	var c kvcachev1alpha1.KVCacheCluster // none if it is gone
	_ = l.cli.Get(context.Background(), client.ObjectKeyFromObject(l.cluster), &c)
	if want := map[bool]time.Duration{true: nodeReportsReadTime}[len(c.Spec.ExpectedCalls) > 0]; err != nil || res != (ctrl.Result{RequeueAfter: want}) {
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
	l.holds("deleted", id2+"="+id2+"[y] | acme<uid-a/3", 3)
	again := listedAs("a", "1", "acme", "x")
	again.UID = "uid-a2"
	if err := l.cli.Create(context.Background(), again); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("made again", id2+"="+id2+"[y] | acme<uid-a/3", 3)
	l.expect("made again", "a", "DataBound", "False", 1,
		`{dataName: "acme", tenantUID: uid-a2, fromTenantUID: uid-a, freeSince: 3, recordID: record-1}`)
	l.expect("made again", "a", "IdentitiesPublished", "False", 1, "DataBound")
	takeover := approval("acme", "uid-a2", "uid-a", "record-1")
	takeover.FreeSince = 3
	l.approve(takeover)
	l.must()
	l.holds("approved", id1+"=acme[x] "+id2+"="+id2+"[y]", 4)
	l.expect("approved", "a", "DataBound", "True", 1, "acme")
	l.approve()
	l.must()
	l.holds("the approval is removed", id1+"=acme[x] "+id2+"="+id2+"[y]", 4)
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
	l.holds("being deleted", "| acme<uid-a/2", 2)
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

func (l *listTest) remove(o client.Object) {
	l.Helper()
	if err := l.cli.Delete(context.Background(), o); err != nil {
		l.Fatal(err)
	}
}

func (l *listTest) create(o client.Object) {
	l.Helper()
	if err := l.cli.Create(context.Background(), o); err != nil {
		l.Fatal(err)
	}
}

func TestTheRecordOfTheListCanBeLost(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.must()
	first := l.record()
	l.remove(l.get("a"))
	l.must()
	l.holds("deleted", "| acme<uid-a/2", 2)

	// Somebody writes an old one back into the same ConfigMap.
	old := l.record()
	old.Data = first.Data
	if err := l.cli.Update(context.Background(), old); err != nil {
		t.Fatal(err)
	}
	l.must()
	l.holds("the record is old", "| acme<uid-a/2", 2)
	volumes := func(when, want string) { // nobody knows whether there was a takeover meanwhile
		t.Helper()
		if got := l.record().Data[volumesVersionKey]; got != want {
			t.Errorf("%s: the version of the volumes is %q, want %q", when, got, want)
		}
	}
	volumes("the record is old", "1")

	// etcd still knows the owners.
	l.remove(l.record())
	l.must()
	l.holds("the record is gone", "| acme<uid-a/2", 2)
	volumes("the record is gone", "1")

	// So a tenant does not get back what it gave up before the last takeover.
	record := l.record()
	record.Data[volumesVersionKey] = "7"
	if err := l.cli.Update(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	l.create(listedAs("b", "2", "beta"))
	approved := approval("beta", "uid-b", "", string(record.UID))
	approved.VolumesVersion = 7
	l.approve(approved)
	l.must()
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = "gamma" })
	approved.DataName = "gamma"
	l.approve(approved)
	l.must()
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = "beta" })
	l.remove(l.record())
	l.must()
	volumes("the record is gone again", "8")
	l.expect("it goes back", "b", "DataBound", "False", 3, "fromTenantUID: uid-b")

	record = l.record()
	record.Data[volumesVersionKey] = "x"
	if err := l.cli.Update(context.Background(), record); err != nil {
		t.Fatal(err)
	}
	if _, err := l.reconcile(); err != nil {
		t.Fatal(err)
	}
	l.expect("a version that is no number", "b", "IdentitiesPublished", "False", 3, `volumesVersion is "x"`)
}

// After that nobody knows whose data the volumes hold. The approvals that are still
// there are from before.
func TestApprovalsEndWithTheirRecord(t *testing.T) {
	a := listedAs("a", "1", "acme", "x")
	l := newListTest(t, a, listedAs("b", "2", "", "y"))
	l.must()
	l.holds("at first", id1+"=acme[x] "+id2+"="+id2+"[y]", 1)
	backup := l.record()

	l.remove(l.record())
	*l.etcd = memListEtcd{}
	l.must()
	l.holds("both are gone", "", 1)
	l.expect("both are gone", "a", "DataBound", "False", 1, "recordID: record-2")
	l.expect("both are gone", "b", "DataBound", "False", 1, `dataName: "`+id2+`", tenantUID: uid-b, recordID: record-2`)
	l.approve(approval("acme", "uid-a", "", "record-2"), approval(id2, "uid-b", "", "record-2"))
	l.must()
	l.holds("approved again", id1+"=acme[x] "+id2+"="+id2+"[y]", 2)

	// A backup knows the owners of its time, and may not know the later ones.
	l.remove(l.record())
	*l.etcd = memListEtcd{}
	backup.ResourceVersion = ""
	l.create(backup)
	l.create(listedAs("c", "3", ""))
	l.must()
	l.holds("restored", id1+"=acme[x] "+id2+"="+id2+"[y]", 1)
	l.expect("restored", "c", "DataBound", "False", 1, "recordID: record-3")
}

// What was read at the beginning may not be true any more when the record is written.
func TestAnApprovalThatIsWithdrawnMeanwhile(t *testing.T) {
	for name, change := range map[string]func(*listTest){
		"withdrawn":                  func(l *listTest) { l.approve() },
		"withdrawn for the identity": func(l *listTest) { l.let("x@uid-b") },
		"for another one now": func(l *listTest) {
			l.approve(approval("acme", "uid-b", "", "record-1"))
		},
		"the cluster is deleted": func(l *listTest) { l.remove(l.cluster) },
		"the cluster is being deleted": func(l *listTest) {
			c := l.cluster.DeepCopy()
			if err := l.cli.Get(context.Background(), client.ObjectKeyFromObject(c), c); err != nil {
				l.Fatal(err)
			}
			c.Finalizers = []string{"example.org/wait"}
			if err := l.cli.Update(context.Background(), c); err != nil {
				l.Fatal(err)
			}
			l.remove(c)
		},
		"and made again": func(l *listTest) {
			c := l.cluster.DeepCopy()
			l.remove(l.cluster)
			c.UID, c.ResourceVersion = "another", ""
			l.create(c)
		},
	} {
		l := newListTest(t, listedAs("a", "1", "acme", "x"))
		l.etcd.got = func() { l.etcd.got = nil; change(l) }
		if _, err := l.reconcile(); !errors.Is(err, errTenantListChanged) {
			t.Errorf("%s: %v", name, err)
		}
		if _, ok := l.record().Data[tenantListKey]; ok || l.etcd.body != "" {
			t.Errorf("%s: %v, %s", name, l.record().Data, l.etcd.body)
		}
	}
}

func TestApprovedIdentities(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "", "x", "y"), listedAs("b", "2", "", "y"))
	l.let("x@uid-a")
	l.must()
	l.holds("one of three", id1+"="+id1+"[x] "+id2+"="+id2+"[]", 1)
	l.expect("one of three", "a", "DataBound", "True", 1, "")
	l.expect("one of three", "a", "IdentitiesPublished", "False", 1, `1 of 2 identities; left out: CN "y" is not approved. `+
		`To approve one, copy its entry of allowedIdentities to spec.tenantIdentities of the KVCacheCluster and add tenantUID: uid-a`)
	if c := getCondition(t, l.cli, "a", l.cluster.Namespace, "IdentitiesPublished"); c.Reason != "NeedsApproval" {
		t.Errorf("%+v", c)
	}
	l.let("x@uid-a y@uid-b")
	l.must()
	l.holds("each its own", id1+"="+id1+"[x] "+id2+"="+id2+"[y]", 2)
	l.expect("each its own", "a", "IdentitiesPublished", "False", 1, `left out: CN "y" belongs to KVCacheTenant "b"`)
	if c := getCondition(t, l.cli, "a", l.cluster.Namespace, "IdentitiesPublished"); c.Reason != "IdentityTaken" || strings.Contains(c.Message, "approve") {
		t.Errorf("%+v", c)
	}
	l.let("y@uid-b")
	l.must()
	l.holds("withdrawn", id1+"="+id1+"[] "+id2+"="+id2+"[y]", 3)
	l.expect("withdrawn", "a", "DataBound", "True", 1, "")
}

// Once the record has it, it counts, also when the rest is done later.
func TestAnApprovalThatIsWithdrawnTooLate(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.etcd.got = func() { l.etcd.got = nil; l.etcd.rev++ } // the write to etcd fails
	if _, err := l.reconcile(); err == nil {
		t.Fatal("no error")
	}
	l.approve()
	l.must()
	l.holds("later", id1+"=acme[x]", 1)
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
	if _, written := l.record().Data[tenantListKey]; l.etcd.body != string(theirs) || written {
		t.Errorf("etcd %q, record %v", l.etcd.body, l.record())
	}
}

// Two operators can run at the same time.
func TestTheSlowerOperatorWritesNothing(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.approve(approval("acme", "uid-a", "", "record-1"), approval("beta", "uid-a", "", "record-1"),
		approval("gamma", "uid-a", "", "record-1"), approval("old", "uid-a", "", "record-1"))
	l.must()
	named := func(data string) func(*kvcachev1alpha1.KVCacheTenantSpec) {
		return func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = data }
	}

	// The other one is through, with a newer spec, while this one looks at etcd.
	l.edit("a", named("old"))
	l.etcd.got = func() { l.etcd.got = nil; l.edit("a", named("beta")); l.must() }
	if _, err := l.reconcile(); !apierrors.IsConflict(err) || !strings.Contains(err.Error(), "demo-tenants") {
		t.Errorf("%v", err)
	}
	l.holds("the faster one", id1+"=beta[x] | acme<uid-a/2", 2)
	l.must()
	l.holds("again", id1+"=beta[x] | acme<uid-a/2", 2)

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

// staleCache has not heard of the tenants yet, nor that the approvals were withdrawn.
type staleCache struct {
	client.Client
	cluster *kvcachev1alpha1.KVCacheCluster
}

func (s staleCache) List(context.Context, client.ObjectList, ...client.ListOption) error { return nil }
func (s staleCache) Get(ctx context.Context, key client.ObjectKey, o client.Object, opts ...client.GetOption) error {
	if c, ok := o.(*kvcachev1alpha1.KVCacheCluster); ok {
		s.cluster.DeepCopyInto(c)
		return nil
	}
	return s.Client.Get(ctx, key, o, opts...)
}

func TestTenantListDoesNotTrustTheCache(t *testing.T) {
	l := newListTest(t, listedAs("a", "1", "acme", "x"), listedAs("b", "2", ""))
	l.r.Client, l.r.APIReader = staleCache{l.cli, l.cluster}, l.cli
	l.approve(approval(id2, "uid-b", "", "record-1"))
	l.must()
	l.holds("fresh", id2+"="+id2+"[]", 1)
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
	a := listedAs("a", "1", "acme", "", "x")
	a.Spec.AllowedIdentities[0] = kvcachev1alpha1.TenantIdentity{SpiffeID: "spiffe://example.org/tenant/acme", Kind: "admin"}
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
