package controller

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/status"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// nodeProcesses does with the StatefulSet of the nodes what Kubernetes does, one node at
// a time and the last one first. Each node is a process on this machine.
type nodeProcesses struct {
	*testing.T
	cli  client.Client
	bin  string
	etcd string
	runs map[string]*nodeProcess
	dirs map[string]string // the volume with the sessions, by node

	stays string // this node is not started again for now
}

type nodeProcess struct {
	cmd      *exec.Cmd
	template string
	log      string
	port     string
}

func (n *nodeProcesses) sync() {
	n.Helper()
	sts := nodesOf(n.T, n.cli)
	if sts == nil {
		return
	}
	body, _ := json.Marshal(sts.Spec.Template)
	template, updated, changed := string(body), int32(0), false
	for i := *sts.Spec.Replicas - 1; i >= 0; i-- {
		name := fmt.Sprintf("%s-%d", sts.Name, i)
		p := n.runs[name]
		if p != nil && p.template == template {
			updated++
			continue
		}
		if changed || name == n.stays {
			continue // the next time
		}
		changed = true
		if p != nil {
			if err := errors.Join(p.cmd.Process.Signal(syscall.SIGTERM), p.cmd.Wait()); err != nil {
				n.Errorf("%s: %v", name, err)
			}
		}
		n.runs[name] = n.start(name, sts, template)
		updated++
	}
	sts.Status = appsv1.StatefulSetStatus{Replicas: int32(len(n.runs)), UpdatedReplicas: updated, ReadyReplicas: int32(len(n.runs))}
	if err := n.cli.Status().Update(context.Background(), sts); err != nil {
		n.Fatal(err)
	}
}

func (n *nodeProcesses) start(name string, sts *appsv1.StatefulSet, template string) *nodeProcess {
	n.Helper()
	if n.dirs[name] == "" {
		n.dirs[name] = n.TempDir()
	}
	container := sts.Spec.Template.Spec.Containers[0]
	replace := []string{"$(KVCACHE_NODE_NAME)", name, "$(KVCACHE_POD_IP)", "127.0.0.1", agentStatePath, n.dirs[name],
		strings.Join(EtcdEndpointsFor(sampleCluster(), true), ","), n.etcd}
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Secret == nil {
			continue
		}
		var secret corev1.Secret
		if err := n.cli.Get(context.Background(), client.ObjectKey{Namespace: sts.Namespace, Name: v.Secret.SecretName}, &secret); err != nil {
			n.Fatal(err)
		}
		dir := n.TempDir()
		for _, item := range v.Secret.Items {
			if err := os.WriteFile(dir+"/"+item.Path, secret.Data[item.Key], 0o600); err != nil {
				n.Fatal(err)
			}
		}
		for _, m := range container.VolumeMounts {
			if m.Name == v.Name {
				replace = append(replace, m.MountPath, dir)
			}
		}
	}
	here := strings.NewReplacer(replace...)
	p := &nodeProcess{template: template, log: n.TempDir() + "/log"}
	var args []string
	for _, a := range container.Args {
		args = append(args, here.Replace(a))
	}
	p.cmd = exec.Command(n.bin, append(args, "--listen-address", "127.0.0.1", "--grpc-port", "0", "--metrics-port", "0")...)
	p.cmd.Env = os.Environ()
	for _, e := range container.Env {
		if e.ValueFrom == nil {
			p.cmd.Env = append(p.cmd.Env, e.Name+"="+here.Replace(e.Value))
		}
	}
	out, err := os.Create(p.log)
	if err != nil {
		n.Fatal(err)
	}
	defer out.Close()
	p.cmd.Stdout, p.cmd.Stderr = out, out
	if err := p.cmd.Start(); err != nil {
		n.Fatal(err)
	}
	n.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		_ = p.cmd.Wait()
		if n.Failed() {
			text, _ := os.ReadFile(p.log)
			n.Logf("%s:\n%s", name, text)
		}
	})
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(20 * time.Millisecond) {
		text, _ := os.ReadFile(p.log)
		if m := regexp.MustCompile(`listening \(grpc=(\d+)`).FindSubmatch(text); m != nil {
			p.port = string(m[1])
			return p
		}
	}
	n.Fatalf("%s does not start", name)
	return nil
}

// rawMessages leaves the encoding to the caller. The operator has no stubs of the nodes.
type rawMessages struct{}

func (rawMessages) Marshal(v any) ([]byte, error)      { return *v.(*[]byte), nil }
func (rawMessages) Unmarshal(data []byte, v any) error { *v.(*[]byte) = bytes.Clone(data); return nil }
func (rawMessages) Name() string                       { return "proto" }

func field(number int, value string) string {
	return string([]byte{byte(number<<3 | 2), byte(len(value))}) + value
}

const n0, n1, denied = "demo-nodes-0", "demo-nodes-1", "PermissionDenied"

// realCluster has both controllers and what they need of Kubernetes, and real nodes and etcd.
type realCluster struct {
	*listTest
	main  *KVCacheClusterReconciler
	nodes *nodeProcesses
}

func startRealCluster(t *testing.T, change func(*kvcachev1alpha1.KVCacheClusterSpec), tenants ...*kvcachev1alpha1.KVCacheTenant) *realCluster {
	t.Helper()
	bin := os.Getenv("KVSTORE_NODE_BIN")
	if bin == "" {
		t.Skip("KVSTORE_NODE_BIN is not set")
	}
	e, ctx := startSecuredEtcd(t, change), context.Background()
	_, port, err := net.SplitHostPort(e.address)
	if err != nil {
		t.Fatal(err)
	}
	var etcd appsv1.StatefulSet
	if err := e.k8s.Get(ctx, client.ObjectKey{Namespace: "kvcache", Name: "demo-etcd"}, &etcd); err != nil {
		t.Fatal(err)
	}
	etcd.Status.ReadyReplicas = 1
	if err := e.k8s.Status().Update(ctx, &etcd); err != nil {
		t.Fatal(err)
	}
	for _, x := range tenants {
		if err := e.k8s.Create(ctx, x); err != nil {
			t.Fatal(err)
		}
	}
	return &realCluster{
		&listTest{t, &TenantListReconciler{Client: e.k8s, Etcd: &EtcdTenantLists{K8s: e.k8s}}, e.k8s, nil, e.cluster},
		&KVCacheClusterReconciler{Client: e.k8s, Scheme: e.k8s.Scheme(), EtcdAccess: EtcdUsers{}},
		&nodeProcesses{T: t, cli: e.k8s, bin: bin, etcd: "https://localhost:" + port, runs: map[string]*nodeProcess{}, dirs: map[string]string{}},
	}
}

func (x *realCluster) pass() {
	x.Helper()
	reconcileOnce(x.T, x.main, x.cluster)
	if _, err := x.reconcile(); err != nil && !errors.Is(err, errTenantListChanged) {
		x.Fatal(err)
	}
	x.nodes.sync()
}

func (x *realCluster) until(what string, done func() bool) {
	x.Helper()
	for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if x.pass(); done() {
			return
		}
	}
	c, _ := x.kept()
	var all kvcachev1alpha1.KVCacheTenantList
	_ = x.cli.List(context.Background(), &all)
	for _, t := range all.Items {
		x.Logf("%s: %+v", t.Name, t.Status.Conditions)
	}
	x.Fatalf("%s: %+v", what, c.Status.Conditions)
}

func (x *realCluster) is(typ string, status metav1.ConditionStatus, message string) func() bool {
	return func() bool {
		c := x.condition(typ)
		return c != nil && c.Status == status && strings.Contains(c.Message, message)
	}
}

func (x *realCluster) ofTenant(name, typ, reason string) func() bool {
	return func() bool {
		c := getCondition(x.T, x.cli, name, "kvcache", typ)
		return c != nil && c.Reason == reason && c.ObservedGeneration == x.get(name).Generation
	}
}

// call returns the answer of a node to a client with this CN.
func (x *realCluster) call(node, cn, method, request string) (string, error) {
	x.Helper()
	var secret corev1.Secret
	if err := x.cli.Get(context.Background(), client.ObjectKey{Namespace: "kvcache", Name: MtlsSecretName("demo")}, &secret); err != nil {
		x.Fatal(err)
	}
	crt, key, _, err := issueLeaf(cn, nil, secret.Data["ca.crt"], secret.Data["ca.key"], time.Hour)
	if err != nil {
		x.Fatal(err)
	}
	pair, err := tls.X509KeyPair(crt, key)
	if err != nil {
		x.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AppendCertsFromPEM(secret.Data["ca.crt"])
	conn, err := grpc.Dial("127.0.0.1:"+x.nodes.runs[node].port, grpc.WithTransportCredentials(credentials.NewTLS(
		&tls.Config{RootCAs: pool, Certificates: []tls.Certificate{pair}, ServerName: "demo-nodes"})))
	if err != nil {
		x.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	in, out := []byte(request), []byte{}
	err = conn.Invoke(ctx, method, &in, &out, grpc.ForceCodec(rawMessages{}))
	return string(out), err
}

func (x *realCluster) write(node, cn, item string) error {
	_, err := x.call(node, cn, "/agentstate.v1.AgentState/AppendItems", field(2, "s")+field(3, item))
	return err
}

func (x *realCluster) reads(when, node, cn string, items ...string) { // of the session, or the code
	x.Helper()
	got, err := x.call(node, cn, "/agentstate.v1.AgentState/GetItems", field(2, "s"))
	if err != nil {
		got = status.Code(err).String()
	} else {
		got, _, _ = strings.Cut(got, "\x18") // first_seq
	}
	want := ""
	for _, item := range items {
		if item == denied {
			want = item
		} else {
			want += field(1, item)
		}
	}
	if got != want {
		x.Errorf("%s: %s reads %q from %s, want %q (%v)", when, cn, got, node, want, err)
	}
}

// Where only the list of tenants counts: two real nodes and a real etcd with what the
// operator gives them, from the change of an old cluster to data that another tenant gets.
func TestRealEtcdOnlyTheListCounts(t *testing.T) {
	l := startRealCluster(t, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.NodeReplicas, s.NixlBackend, s.TenantListMaxAgeSeconds = 2, "", seconds(5)
		s.Tier = kvcachev1alpha1.TierSpec{PinnedBytes: "64Mi", DramBytes: "64Mi"}
	}, listedAs("a", "1", "acme", "x"), listedAs("b", "2", "beta", "y"))
	nodes, ctx := l.nodes, context.Background()
	pass, until, is, ofTenant, call, write, reads := l.pass, l.until, l.is, l.ofTenant, l.call, l.write, l.reads
	until("two nodes", func() bool { return len(nodes.runs) == 2 && l.record() != nil && is("EtcdAccessControl", "True", "")() })
	record := string(l.record().UID)
	l.approve(approval("acme", "uid-a", "", record), approval("beta", "uid-b", "", record))
	l.let("x@uid-a y@uid-b x@uid-b")
	until("the list has both", func() bool {
		return ofTenant("a", "DataBound", "Bound")() && ofTenant("b", "IdentitiesPublished", "Published")()
	})
	if err := write(n0, "acme", "of acme"); err != nil { // the CN is the name of the data
		t.Fatal(err)
	}
	reads("everybody gets in", n0, "nobody")

	// The change.
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
	})
	until("it is said what is missing", is("OnlyListedTenants", "False", "missing: ExpectedCallsKept, ExpectedCallsCompared"))
	reads("it waits", n0, "acme", "of acme")
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess.WithoutExpectedCalls = "a test" })
	nodes.stays = n0
	until("one node has changed", is("OnlyListedTenants", "False", "1 of 2 nodes"))
	until("it has a list", func() bool {
		_, err := call(n1, "x", "/agentstate.v1.AgentState/GetItems", field(2, "s"))
		return err == nil
	})
	// The other one goes by the old rule, and what it stores now stays.
	if err := write(n0, "acme", "late"); err != nil {
		t.Error(err)
	}
	reads("one node has changed", n1, "acme", denied)
	lookups := func(node, cn string) (codes []string) { // which node has an entry depends on its tokens
		for i := range 16 {
			if i%4 == 0 {
				pass() // or the lists get too old on a slow machine
			}
			lookup := "\x11" + string(binary.LittleEndian.AppendUint64(nil, 7)) + field(3, string([]byte{byte(i + 1), 1, 1, 1}))
			_, err := call(node, cn, "/kvcache.proto.NodeData/Lookup", lookup)
			codes = append(codes, status.Code(err).String())
		}
		slices.Sort(codes)
		return slices.Compact(codes)
	}
	for _, x := range []struct{ node, cn, want string }{
		{n1, "x", "[OK]"}, // it has looked at the list before it passes a call on
		{n1, "acme", "[" + denied + "]"},
		{n0, "acme", "[OK Unavailable]"}, // it has not, so the new one does not take it
	} {
		if got := fmt.Sprint(lookups(x.node, x.cn)); got != x.want {
			t.Errorf("one node has changed: %s gets %s from %s, want %s", x.cn, got, x.node, x.want)
		}
	}
	nodes.stays = ""
	until("both have changed", is("OnlyListedTenants", "True", ""))
	until("both have a list", is("TenantListCurrent", "True", ""))
	for _, n := range []string{n0, n1} {
		reads("not listed", n, "acme", denied)
	}
	reads("listed for the data", n0, "x", "of acme", "late")
	reads("listed for other data", n0, "y")
	// They pass cached KV on to each other with the certificate of the operator.
	for cn, want := range map[string]string{"x": "[OK]", "acme": "[" + denied + "]"} {
		if got := fmt.Sprint(lookups(n0, cn)); got != want {
			t.Errorf("%s gets %s, want %s", cn, got, want)
		}
	}

	// b gets an identity of a. No node has to be started again for that.
	before := nodes.runs[n0].cmd
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) {
		s.AllowedIdentities = append(s.AllowedIdentities, kvcachev1alpha1.TenantIdentity{CN: "x"})
	})
	until("x is one of b", ofTenant("b", "IdentitiesPublished", "Published"))
	until("the nodes know it", func() bool { return is("TenantListCurrent", "True", "")() && write(n0, "x", "of beta") == nil })
	reads("x is one of b", n0, "y", "of beta")
	if nodes.runs[n0].cmd != before {
		t.Error("the node was started again")
	}

	// b gets the data of a. For that they have to.
	if err := l.cli.Delete(ctx, l.get("a")); err != nil {
		t.Fatal(err)
	}
	pass()
	since := listOf(l.record().Data[tenantListKey]).Version
	l.approve(approval("beta", "uid-b", "", record), kvcachev1alpha1.TenantDataApproval{DataName: "acme", TenantUID: "uid-b",
		FromTenantUID: "uid-a", FreeSince: since, RecordID: record})
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = "acme" })
	until("b waits", ofTenant("b", "DataBound", "WaitsForNodes"))
	for start := time.Now(); time.Since(start) < 6*time.Second; time.Sleep(50 * time.Millisecond) { // longer than a list counts
		pass()
	}
	if !ofTenant("b", "DataBound", "WaitsForNodes")() {
		t.Error("b does not wait any more")
	}
	reads("b waits", n0, "x", "of beta")
	restart := nodesOf(t, l.cli)
	metav1.SetMetaDataAnnotation(&restart.Spec.Template.ObjectMeta, "kubectl.kubernetes.io/restartedAt", "now")
	if err := l.cli.Update(ctx, restart); err != nil {
		t.Fatal(err)
	}
	until("b has the data", ofTenant("b", "DataBound", "Bound"))
	until("the nodes know it", func() bool { return is("TenantListCurrent", "True", "")() && write(n1, "x", "x") == nil })
	reads("b has the data", n0, "x", "of acme", "late")
	reads("b has the data", n0, "y", "of acme", "late")
	if nodes.runs[n0].cmd == before {
		t.Error("the node was not started again")
	}
}

// A cluster that never let in anybody else. A tenant needs no approval for data that is
// called like its ID, but its identities do, and nobody else gets in at any time.
func TestRealEtcdOnlyTheListCountsFromTheStart(t *testing.T) {
	l := startRealCluster(t, func(s *kvcachev1alpha1.KVCacheClusterSpec) {
		s.NodeReplicas, s.NixlBackend, s.TenantListMaxAgeSeconds = 1, "", seconds(5)
		s.Tier = kvcachev1alpha1.TierSpec{PinnedBytes: "64Mi", DramBytes: "64Mi"}
		s.TenantAccess = &kvcachev1alpha1.TenantAccessSpec{Mode: "OnlyListed"}
	}, listedAs("a", "1", "", "x"), listedAs("b", "2", "beta", "y"))
	l.let("x@uid-a y@uid-b")
	l.pass()
	if err := l.write(n0, "x", "early"); err == nil {
		t.Error("a node without a list lets somebody in")
	}
	l.until("the node has the list", func() bool { return l.is("TenantListCurrent", "True", "")() && l.is("OnlyListedTenants", "True", "")() })
	l.until("a has its data", l.ofTenant("a", "DataBound", "Bound"))
	l.until("b waits", l.ofTenant("b", "DataBound", "NeedsApproval"))
	if err := l.write(n0, "x", "of a"); err != nil {
		t.Fatal(err)
	}
	l.reads("new", n0, "x", "of a")
	for _, cn := range []string{"y", "beta", "acme", id1} { // the last one is called like the data of a
		l.reads("not listed", n0, cn, denied)
	}

	// Everybody is to get in. From then on others can store something under the ID of a new tenant.
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantAccess = nil })
	l.until("the old rule", func() bool { return !hasFlag(nodesOf(t, l.cli)) })
	if err := l.write(n0, id2, "of somebody"); err != nil {
		t.Fatal(err)
	}
	l.edit("b", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.DataName = "" })
	l.pass()
	l.until("b waits again", l.ofTenant("b", "DataBound", "NeedsApproval"))
	l.until("so does a", l.ofTenant("a", "DataBound", "NeedsApproval"))
}
