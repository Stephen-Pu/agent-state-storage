package controller

import (
	"bufio"
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	kvcachev1alpha1 "github.com/Stephen-Pu/kvcache/operator/api/v1alpha1"
)

// These tests need a real etcd: KVCACHE_TEST_ETCD names a binary built from
// src/control-plane/internal/testetcd.

// startEtcd starts an empty etcd with the certificate in `secret`, or without
// TLS. The names of the pods of the sample cluster lead to it.
func startEtcd(t *testing.T, secret *corev1.Secret) (address string) {
	t.Helper()
	bin := os.Getenv("KVCACHE_TEST_ETCD")
	if bin == "" {
		t.Skip("KVCACHE_TEST_ETCD is not set")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	address = ln.Addr().String()
	ln.Close()

	dir := t.TempDir()
	args := []string{"--data-dir=" + dir + "/data", "--listen-client-urls=http://" + address}
	if secret != nil {
		for _, f := range []string{"tls.crt", "tls.key"} {
			if err := os.WriteFile(dir+"/"+f, secret.Data[f], 0o600); err != nil {
				t.Fatal(err)
			}
		}
		args = []string{args[0], "--listen-client-urls=https://" + address,
			"--cert-file=" + dir + "/tls.crt", "--key-file=" + dir + "/tls.key"}
	}
	cmd := exec.Command(bin, args...)
	out, err := cmd.StderrPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	for s := bufio.NewScanner(out); ; {
		if !s.Scan() {
			t.Fatal("etcd did not start")
		}
		if strings.HasSuffix(s.Text(), "ready") {
			break
		}
	}
	go func() { _, _ = io.Copy(io.Discard, out) }()

	etcdDialOptions = []grpc.DialOption{grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "tcp", address)
	})}
	t.Cleanup(func() { etcdDialOptions = nil })
	return address
}

// as logs in to etcd; without a user, it does not.
func as(t *testing.T, c *kvcachev1alpha1.KVCacheCluster, secret *corev1.Secret, user string) *clientv3.Client {
	t.Helper()
	cli, err := newEtcdClient(context.Background(), EtcdEndpointsFor(c, true), 5*time.Second, func(cfg *clientv3.Config) {
		pool := x509.NewCertPool()
		pool.AppendCertsFromPEM(secret.Data["ca.crt"])
		cfg.TLS = &tls.Config{RootCAs: pool}
		if user != "" {
			cfg.Username, cfg.Password = user, string(secret.Data[user+".password"])
		}
	})
	if err != nil {
		t.Fatalf("log in as %q: %v", user, err)
	}
	t.Cleanup(func() { cli.Close() })
	return cli
}

type securedEtcd struct {
	cluster *kvcachev1alpha1.KVCacheCluster
	secret  *corev1.Secret
	k8s     client.Client
	address string
}

func startSecuredEtcd(t *testing.T, change ...func(*kvcachev1alpha1.KVCacheClusterSpec)) securedEtcd {
	t.Helper()
	c := sampleCluster()
	c.UID = "uid-demo"
	for _, f := range change {
		f(&c.Spec)
	}
	r, cli := newReconciler(t, c)
	cli = withUIDs(cli)
	r.Client = cli
	reconcileOnce(t, r, c)
	secret := accessSecret(t, cli, c)
	return securedEtcd{c, secret, cli, startEtcd(t, secret)}
}

func (e securedEtcd) setUp(t *testing.T) {
	t.Helper()
	if err := (EtcdUsers{}).SetUp(context.Background(), EtcdEndpointsFor(e.cluster, true), e.secret); err != nil {
		t.Fatal(err)
	}
}

func testTenant(c *kvcachev1alpha1.KVCacheCluster) *kvcachev1alpha1.KVCacheTenant {
	return &kvcachev1alpha1.KVCacheTenant{Spec: kvcachev1alpha1.KVCacheTenantSpec{
		TenantID: strings.Repeat("ab", 16), ClusterRef: c.Name,
	}}
}

func (e securedEtcd) publish() error {
	ctx := context.Background()
	list, err := (&EtcdTenantLists{K8s: e.k8s}).Open(ctx, e.cluster)
	if err == nil {
		defer list.Close()
		var live publishedKeys
		if live, err = list.Get(ctx); err == nil {
			_, err = list.Put(ctx, live, "{}", "")
		}
	}
	return errors.Join((&EtcdTenantPublisher{K8s: e.k8s}).Publish(ctx, e.cluster, testTenant(e.cluster)), err)
}

func TestRealEtcdEachUserWritesItsOwnKeys(t *testing.T) {
	e, ctx := startSecuredEtcd(t), context.Background()
	e.setUp(t)

	keys := []string{"/kvcache/nodes/n1", "/kvcache/sketches/n1", "/kvcache/cluster/view", "/kvcache/drain/n1",
		"/kvcache/tenants/demo/t", "/kvcache/identities/demo/t/i", "/kvcache/identity-checks/demo/n/i",
		"/kvcache/identity-questions/demo/i", "/kvcache/identities/demo/answers", "/cp/leader/1", etcdSetUpKey, "/other"}
	for user, want := range map[string][2]string{ // which of the keys it can read and write
		"node":          {"rrrrrrrrr---", "ww----ww----"},
		"control-plane": {"rrrrrrrrrr--", "w-w------w--"},
		"kvctl":         {"rrrrrrrrr---", "---w--------"},
		"agent":         {"--r---------", "------------"},
		"":              {"------------", "------------"},
		"root":          {"rrrrrrrrrrrr", "wwwwwwwwwwww"},
	} {
		cli, read, write := as(t, e.cluster, e.secret, user), "", ""
		try := func(err error, yes string) string {
			switch {
			case err == nil:
				return yes
			case errors.Is(err, rpctypes.ErrPermissionDenied), user == "" && errors.Is(err, rpctypes.ErrUserEmpty):
				return "-"
			}
			t.Errorf("%q: %v", user, err)
			return "?"
		}
		for _, k := range keys {
			_, err := cli.Get(ctx, k)
			read += try(err, "r")
			if user == "root" && k == etcdSetUpKey {
				write += "w" // keep the mark
				continue
			}
			_, err = cli.Put(ctx, k, "x")
			write += try(err, "w")
		}
		if read != want[0] || write != want[1] {
			t.Errorf("%q reads %s and writes %s, want %v", user, read, write, want)
		}
	}
	// What the clients read is whole prefixes.
	for user, prefix := range map[string]string{"node": "/kvcache/identities/", "control-plane": "/kvcache/nodes/",
		"kvctl": "/kvcache/drain/", "agent": "/kvcache/cluster/"} {
		if _, err := as(t, e.cluster, e.secret, user).Get(ctx, prefix, clientv3.WithPrefix()); err != nil {
			t.Errorf("%s lists %s: %v", user, prefix, err)
		}
	}
}

// Until authentication is on, anyone can write. Nothing of that may stay.
func TestRealEtcdDropsWhatWasWrittenBeforeSetUp(t *testing.T) {
	e, ctx := startSecuredEtcd(t), context.Background()
	anyone := as(t, e.cluster, e.secret, "")
	must := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	lease, err := anyone.Grant(ctx, 600)
	must(lease, err)
	must(anyone.Put(ctx, "/kvcache/identities/demo/t/eve", "x"))
	must(anyone.Put(ctx, "/kvcache/nodes/eve", "x", clientv3.WithLease(lease.ID)))
	must(anyone.Put(ctx, etcdSetUpKey, "x"))
	must(anyone.UserAdd(ctx, "root", "eve"))
	must(anyone.UserAdd(ctx, "eve", "eve"))
	must(anyone.UserAdd(ctx, "node", "eve"))
	must(anyone.RoleAdd(ctx, "node"))
	must(anyone.RoleAdd(ctx, "root"))
	must(anyone.RoleAdd(ctx, "all"))
	must(anyone.RoleGrantPermission(ctx, "all", "\x00", "\x00", clientv3.PermissionType(clientv3.PermReadWrite)))
	must(anyone.RoleGrantPermission(ctx, "node", "/kvcache/identities/", "/kvcache/identities0",
		clientv3.PermissionType(clientv3.PermReadWrite)))
	must(anyone.UserGrantRole(ctx, "eve", "root"))
	must(anyone.UserGrantRole(ctx, "node", "all"))

	if err := e.publish(); err == nil || !strings.Contains(err.Error(), "not set up yet") {
		t.Errorf("published before access control was set up: %v", err)
	}
	e.setUp(t)

	root := as(t, e.cluster, e.secret, "root")
	all, err := root.Get(ctx, "\x00", clientv3.WithFromKey())
	must(all, err)
	if len(all.Kvs) != 1 || string(all.Kvs[0].Key) != etcdSetUpKey {
		t.Errorf("still there: %v", all.Kvs)
	}
	leases, err := root.Leases(ctx)
	must(leases, err)
	if len(leases.Leases) != 0 {
		t.Errorf("leases %v", leases.Leases)
	}
	users, err := root.UserList(ctx)
	must(users, err)
	roles, err := root.RoleList(ctx)
	must(roles, err)
	want := "[agent control-plane kvctl node root]"
	if fmt.Sprint(users.Users) != want || fmt.Sprint(roles.Roles) != want {
		t.Errorf("users %v, roles %v", users.Users, roles.Roles)
	}
	if _, err := as(t, e.cluster, e.secret, "node").Put(ctx, "/kvcache/identities/demo/t/eve", "x"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("a node writes identities: %v", err)
	}

	// From here on nothing is dropped.
	if err := e.publish(); err != nil {
		t.Fatal(err)
	}
	e.setUp(t)
	got, err := root.Get(ctx, "/kvcache/", clientv3.WithPrefix(), clientv3.WithKeysOnly())
	must(got, err)
	if len(got.Kvs) != 2 {
		t.Errorf("after publishing: %v", got.Kvs)
	}
}

func TestRealEtcdSetUpChangesOnlyWhatIsWrong(t *testing.T) {
	e, ctx := startSecuredEtcd(t), context.Background()
	e.setUp(t)
	root := as(t, e.cluster, e.secret, "root")
	revision := func() uint64 {
		s, err := root.AuthStatus(ctx)
		if err != nil {
			t.Fatal(err)
		}
		return s.AuthRevision
	}
	before := revision()
	e.setUp(t)
	if after := revision(); after != before {
		t.Errorf("auth revision %d, was %d: everyone has to log in again", after, before)
	}

	// A Secret from a backup, a permission given by hand, a user taken away.
	for _, err := range []error{
		second(root.UserChangePassword(ctx, "node", "other")),
		second(root.RoleGrantPermission(ctx, "agent", "/kvcache/", "/kvcache0", clientv3.PermissionType(clientv3.PermRead))),
		second(root.UserGrantRole(ctx, "node", "root")),
		second(root.UserRevokeRole(ctx, "control-plane", "control-plane")),
		second(root.UserDelete(ctx, "kvctl")),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	e.setUp(t)
	node := as(t, e.cluster, e.secret, "node")
	if _, err := node.Put(ctx, "/kvcache/nodes/n1", "x"); err != nil {
		t.Error(err)
	}
	if _, err := node.Put(ctx, "/kvcache/identities/demo/t/eve", "x"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("a node writes identities: %v", err)
	}
	if _, err := as(t, e.cluster, e.secret, "agent").Get(ctx, "/kvcache/nodes/n1"); !errors.Is(err, rpctypes.ErrPermissionDenied) {
		t.Errorf("agent reads the nodes: %v", err)
	}
	if _, err := as(t, e.cluster, e.secret, "control-plane").Put(ctx, "/kvcache/cluster/view", "x"); err != nil {
		t.Error(err)
	}
	if _, err := as(t, e.cluster, e.secret, "kvctl").Put(ctx, "/kvcache/drain/n1", "x"); err != nil {
		t.Error(err)
	}
}

func second[T any](_ T, err error) error { return err }

func TestRealEtcdWithAnotherRootPassword(t *testing.T) {
	e := startSecuredEtcd(t)
	e.setUp(t)
	other := e.secret.DeepCopy()
	other.Data["root.password"] = []byte("another")
	err := (EtcdUsers{}).SetUp(context.Background(), EtcdEndpointsFor(e.cluster, true), other)
	if !errors.Is(err, errEtcdPassword) {
		t.Errorf("%v", err)
	}
}

// Kubernetes asks for it without a user, and does not check the certificate.
func TestRealEtcdIsHealthyWithAccessControl(t *testing.T) {
	e := startSecuredEtcd(t)
	e.setUp(t)
	web := http.Client{Timeout: 5 * time.Second,
		Transport: &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}}
	resp, err := web.Get("https://" + e.address + "/health")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Errorf("status %d", resp.StatusCode)
	}
}

func TestRealEtcdWithoutAccessControlTakesTenants(t *testing.T) {
	c := sampleCluster()
	r, cli := newReconciler(t, c)
	openEtcd(t, r, c)
	startEtcd(t, nil)
	if err := (securedEtcd{cluster: c, k8s: cli}).publish(); err != nil {
		t.Fatal(err)
	}
}

func TestRealEtcdTenantList(t *testing.T) {
	e, ctx := startSecuredEtcd(t), context.Background()
	e.setUp(t)
	root := as(t, e.cluster, e.secret, "root")
	// What older operators wrote, and what belongs to others.
	mine := []string{"/kvcache/identities/demo/" + id1 + "/a", "/kvcache/identities/demo/b/a", "/kvcache/identities/demo/list/a", "/kvcache/identities/demo/z"}
	others := []string{"/kvcache/identities/demo", "/kvcache/identities/demo-2/list", "/kvcache/identities/dem/list",
		"/kvcache/identities/demo0", "/kvcache/tenants/demo/" + id1}
	for _, k := range append(append([]string{}, mine...), others...) {
		if _, err := root.Put(ctx, k, "x"); err != nil {
			t.Fatal(err)
		}
	}
	holds := func(when string, want ...string) {
		t.Helper()
		resp, err := root.Get(ctx, "/kvcache/", clientv3.WithPrefix())
		if err != nil {
			t.Fatal(err)
		}
		var got []string
		for _, kv := range resp.Kvs {
			s := string(kv.Key)
			if s == TenantListEtcdKey("demo") || s == tenantListAnswersKey("demo") {
				s += "=" + string(kv.Value)
			}
			got = append(got, s)
		}
		sort.Strings(want)
		sort.Strings(got)
		if !reflect.DeepEqual(got, want) {
			t.Errorf("%s: %q\nwant %q", when, got, want)
		}
	}
	list, err := (&EtcdTenantLists{K8s: e.k8s}).Open(ctx, e.cluster)
	if err != nil {
		t.Fatal(err)
	}
	defer list.Close()
	none, err := list.Get(ctx)
	if none != (publishedKeys{}) || err != nil {
		t.Errorf("no list: %+v, %v", none, err)
	}
	if _, err := list.Put(ctx, publishedKeys{revision: 5}, "wrong", "wrong"); !errors.Is(err, errTenantListChanged) {
		t.Errorf("a revision that the key does not have: %v", err)
	}
	holds("refused", append(append([]string{}, mine...), others...)...)

	first, err := list.Put(ctx, none, "one", "")
	if err != nil {
		t.Fatal(err)
	}
	holds("written", append([]string{TenantListEtcdKey("demo") + "=one"}, others...)...)
	answers := "/kvcache/identities/demo/answers"
	second, err := list.Put(ctx, first, "two", "for two")
	if err != nil {
		t.Fatal(err)
	}
	holds("with answers", append([]string{TenantListEtcdKey("demo") + "=two", answers + "=for two"}, others...)...)
	for _, old := range []publishedKeys{none, first} {
		for _, body := range []string{"wrong", old.list} { // also if only the answers are new
			if _, err := list.Put(ctx, old, body, "wrong"); !errors.Is(err, errTenantListChanged) {
				t.Errorf("an old revision: %v", err)
			}
		}
	}
	for _, want := range []publishedKeys{second, {"two", "more", second.revision}, {"three", "more", 0}} {
		more := want.answers
		if want.list == "three" {
			more = "" // the old ones stay
		}
		got, err := list.Put(ctx, second, want.list, more)
		if err != nil {
			t.Fatal(err)
		}
		if want.revision == 0 {
			want.revision = got.revision
		}
		if there, err := list.Get(ctx); got != want || there != want || err != nil {
			t.Errorf("%+v, then %+v, %v; want %+v", got, there, err, want)
		}
		second = got
	}

	node := as(t, e.cluster, e.secret, "node")
	earlier, err := node.Put(ctx, "/kvcache/identity-questions/demo/p1", `{"node":"n","question":"q0"}`)
	if err != nil {
		t.Fatal(err)
	}
	for _, kv := range [][2]string{{"demo/p1", `{"node":"n","question":"q1","only_listed":true,"list":7,"first":4,"max_age":60}`}, {"demo/p2", `{"node":"n"}`}, {"demo/p3", "x"},
		{"demo/p4", `{"question":"` + strings.Repeat("q", 200) + `"}`}, {"demo/" + strings.Repeat("p", 200), `{"question":"q"}`},
		{"demo-2/p5", `{"question":"q5"}`}} {
		if _, err := node.Put(ctx, "/kvcache/identity-questions/"+kv[0], kv[1]); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := node.Put(ctx, "/kvcache/nodes/n", "x"); err != nil {
		t.Fatal(err)
	}
	got, err := list.Questions(ctx)
	if err != nil || len(got.Processes) != 1 || got.Processes[0].created != earlier.Header.Revision {
		t.Fatalf("the questions are %+v, %v", got, err)
	}
	got.Processes[0].created = 0
	want := askingNodes{[]askingProcess{{Node: "n", Question: "q1", OnlyListed: true, List: 7, First: 4, MaxAge: 60, id: "p1"}}, map[string]bool{"n": true}}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("the questions are %+v, want %+v", got, want)
	}
}

// etcdOf is for a test whose KVCacheCluster is in two API servers, each with its own UID.
type etcdOf struct {
	*EtcdTenantLists
	cluster *kvcachev1alpha1.KVCacheCluster
}

func (e etcdOf) Open(ctx context.Context, _ *kvcachev1alpha1.KVCacheCluster) (TenantListKey, error) {
	return e.EtcdTenantLists.Open(ctx, e.cluster)
}

// The node and the control plane are running already when access control is set
// up, and register again after it. The node keeps the list of tenants meanwhile and
// follows it afterwards. KVSTORE_NODE_BIN and KVCACHE_CP_BIN name their binaries.
func TestRealEtcdNodeAndControlPlaneRegister(t *testing.T) {
	node, cp := os.Getenv("KVSTORE_NODE_BIN"), os.Getenv("KVCACHE_CP_BIN")
	if node == "" || cp == "" {
		t.Skip("KVSTORE_NODE_BIN or KVCACHE_CP_BIN is not set")
	}
	e, ctx := startSecuredEtcd(t), context.Background()
	_, port, err := net.SplitHostPort(e.address)
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "https://localhost:" + port
	stop := map[string]func() error{}
	run := func(user, bin string, args ...string) func() string {
		dir := t.TempDir()
		for name, data := range map[string][]byte{"ca.crt": e.secret.Data["ca.crt"], "password": e.secret.Data[user+".password"],
			"tls.crt": e.secret.Data["tls.crt"], "tls.key": e.secret.Data["tls.key"]} {
			if err := os.WriteFile(dir+"/"+name, data, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		for i := range args {
			args[i] = strings.ReplaceAll(args[i], "DIR", dir)
		}
		out, err := os.Create(dir + "/log")
		if err != nil {
			t.Fatal(err)
		}
		cmd := exec.Command(bin, args...)
		cmd.Env = append(os.Environ(), "KVCACHE_ETCD_CA="+dir+"/ca.crt", "KVCACHE_ETCD_USER="+user,
			"KVCACHE_ETCD_PASSWORD_FILE="+dir+"/password", "KVCACHE_CLUSTER_NAME="+e.cluster.Name,
			"KVCACHE_TENANT_LIST_MAX_AGE_SECONDS=3")
		cmd.Stdout, cmd.Stderr = out, out
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		log := func() string {
			text, _ := os.ReadFile(out.Name())
			return string(text)
		}
		stop[user] = func() error { return errors.Join(cmd.Process.Signal(syscall.SIGTERM), cmd.Wait()) }
		t.Cleanup(func() {
			_ = cmd.Process.Kill()
			_ = cmd.Wait()
			if t.Failed() {
				t.Logf("%s:\n%s", user, log())
			}
		})
		return log
	}
	nodeLog := run("node", node, "--node-id", "demo-nodes-0", "--etcd-endpoints", endpoint, "--advertise-host", "127.0.0.1",
		"--listen-address", "127.0.0.1", "--grpc-port", "0", "--metrics-port", "0",
		"--tls-ca", "DIR/ca.crt", "--tls-cert", "DIR/tls.crt", "--tls-key", "DIR/tls.key")
	run("control-plane", cp, "--etcd-endpoints", endpoint, "--listen", "127.0.0.1:0", "--grpc-listen", "127.0.0.1:0")

	view := func(cli *clientv3.Client) string {
		resp, err := cli.Get(ctx, "/kvcache/cluster/view")
		if err != nil || len(resp.Kvs) == 0 {
			return ""
		}
		return string(resp.Kvs[0].Value)
	}
	wait := func(cli *clientv3.Client, after int64) int64 {
		t.Helper()
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			resp, err := cli.Get(ctx, "/kvcache/nodes/demo-nodes-0")
			if err == nil && len(resp.Kvs) == 1 && resp.Kvs[0].CreateRevision > after && strings.Contains(view(cli), `"demo-nodes-0"`) {
				return resp.Header.Revision
			}
		}
		t.Fatal("the node is not in the view")
		return 0
	}
	metric := func(name string) string { // "" if the node does not answer
		port := regexp.MustCompile(`listening \(grpc=\d+ metrics=(\d+)`).FindStringSubmatch(nodeLog())
		if port == nil {
			return ""
		}
		resp, err := http.Get("http://127.0.0.1:" + port[1] + "/metrics")
		if err != nil {
			return ""
		}
		defer resp.Body.Close()
		text, _ := io.ReadAll(resp.Body)
		m := regexp.MustCompile(`(?m)^` + name + ` (\S+)$`).FindSubmatch(text)
		if m == nil {
			return ""
		}
		return string(m[1])
	}
	// The version of the list that the node counts with.
	nodeHas := func(when, want string) {
		t.Helper()
		got := ""
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			if got = metric("kvcache_identity_list_version"); got == want {
				return
			}
		}
		t.Fatalf("%s: the node has version %q of the list, want %s", when, got, want)
	}
	before := wait(as(t, e.cluster, e.secret, ""), 0)
	nodeHas("before the first list", "0")
	e.setUp(t)
	wait(as(t, e.cluster, e.secret, "root"), before)

	l := newListTest(t, listedAs("a", "1", "acme", "x"))
	l.r.Etcd = etcdOf{&EtcdTenantLists{K8s: e.k8s}, e.cluster}
	l.must()
	nodeHas("the first list", "1")
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.NodeReplicas = 1 })
	l.calls(kvcachev1alpha1.ExpectedCall{API: "session", CN: "x"})
	l.must()
	l.edit("a", func(s *kvcachev1alpha1.KVCacheTenantSpec) { s.AllowedIdentities = nil })
	l.must()
	nodeHas("the second list", "2")

	// Nobody has answered the node so far. Then the operator does, for twice the limit
	// of the node, and then it stops. etcd is there all the time.
	age := func() float64 {
		n, err := strconv.ParseFloat(metric("kvcache_identity_list_age_seconds"), 64)
		if err != nil {
			t.Error(err)
		}
		return n
	}
	if got := age(); !math.IsInf(got, 1) {
		t.Errorf("without an answer the list is %v s old", got)
	}
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantListMaxAgeSeconds = seconds(10) })
	oldest := math.Inf(1)
	for start := time.Now(); time.Since(start) < 7*time.Second; time.Sleep(200 * time.Millisecond) {
		if res, err := l.reconcile(); err != nil || res.RequeueAfter > time.Second {
			t.Fatalf("%+v, %v", res, err)
		}
		switch got := age(); {
		case time.Since(start) < time.Second:
			oldest = 0
		case got > oldest:
			oldest = got
		}
	}
	if oldest >= 3 { // then it would not count any more
		t.Errorf("the list was %v s old although the operator answered", oldest)
	}
	time.Sleep(1500 * time.Millisecond)
	if one := age(); one < 1.4 {
		t.Errorf("the list is %v s old although nobody answers", one)
	}
	l.editCluster(func(s *kvcachev1alpha1.KVCacheClusterSpec) { s.TenantListMaxAgeSeconds = nil })

	// The node says so as well, and that it has ended.
	reported := func(state string) *metav1.Condition {
		t.Helper()
		var r callReport
		for end := time.Now().Add(20 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
			l.must()
			if r, err = l.report(); err == nil && len(r.Nodes) == 1 && r.Nodes[0].State == state {
				return l.condition("ExpectedCallsCompared")
			}
		}
		t.Fatalf("%+v, %v; want %q", r, err, state)
		return nil
	}
	if c := reported(nodeCompared); c.Status != "True" {
		t.Errorf("%+v", c)
	}
	if err := stop["node"](); err != nil {
		t.Error(err)
	}
	if c := reported(nodeStopped); c.Status != "False" || c.Reason != "NotConfirmed" {
		t.Errorf("%+v", c)
	}
}
