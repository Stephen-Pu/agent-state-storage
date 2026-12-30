//go:build integration

package main

import (
	"context"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/client/v3/concurrency"
	"go.etcd.io/etcd/server/v3/embed"

	myetcd "github.com/Stephen-Pu/kvcache/control-plane/internal/etcd"
	"github.com/Stephen-Pu/kvcache/control-plane/internal/membership"
)

func TestConnectsOnceEtcdComesUp(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Second)
	defer cancel()
	addr := closedPort(t)
	done := make(chan error, 1)
	go func() {
		cli, err := dialEtcdWithRetry(ctx, myetcd.Config{Endpoints: []string{addr}})
		if err == nil {
			cli.Close()
		}
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("returned before etcd was there: %v", err)
	case <-time.After(time.Second):
	}

	startEtcd(t, addr)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func startEtcd(t *testing.T, addr string) {
	t.Helper()
	t.Cleanup(startEtcdIn(t, addr, t.TempDir()).Close)
}

func startEtcdIn(t *testing.T, addr, dir string) *embed.Etcd {
	t.Helper()
	client := url.URL{Scheme: "http", Host: addr}
	peer := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	cfg := embed.NewConfig()
	cfg.Dir = dir
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{client}, []url.URL{client}
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{peer}, []url.URL{peer}
	cfg.InitialCluster = "default=" + peer.String()
	cfg.LogLevel = "error"
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	<-e.Server.ReadyNotify()
	return e
}

// connect returns a connection to etcd that is closed with the test.
func connect(t *testing.T, addr string) *myetcd.Client {
	t.Helper()
	cli, err := myetcd.New(myetcd.Config{Endpoints: []string{addr}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { cli.Close() })
	return cli
}

// elect runs the control plane's election until the test ends.
func elect(t *testing.T, cli *myetcd.Client) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		runElection(ctx, cli.Raw(), "/cp/leader", 5, membership.NewRegistry(cli))
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-stopped:
		case <-time.After(10 * time.Second):
			t.Error("the election does not stop")
		}
	})
}

// waitForView returns when a view is published, with this in it.
func waitForView(t *testing.T, cli *myetcd.Client, with ...string) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if v, err := cli.Get(context.Background(), membership.ViewKey); err == nil && v != nil && (len(with) == 0 || strings.Contains(string(v), with[0])) {
			return
		}
	}
	t.Fatalf("nobody publishes the view %v", with)
}

func revokeAllLeases(t *testing.T, cli *myetcd.Client) {
	t.Helper()
	ctx := context.Background()
	all, err := cli.Raw().Leases(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range all.Leases {
		if _, err := cli.Raw().Revoke(ctx, l.ID); err != nil {
			t.Fatal(err)
		}
	}
	if v, err := cli.Get(ctx, membership.ViewKey); err != nil || v != nil {
		t.Fatalf("the view is still there (%v)", err)
	}
}

// A lease ends when etcd is away for longer than that. The view goes with it,
// and what is written with the old lease is refused.
func TestLeaderWithoutItsLeaseIsElectedAgain(t *testing.T) {
	t.Parallel()
	addr := closedPort(t)
	startEtcd(t, addr)
	admin := connect(t, addr)
	elect(t, connect(t, addr))
	waitForView(t, admin)
	revokeAllLeases(t, admin)
	waitForView(t, admin)
}

// The same for one that waits for its turn.
func TestFollowerWithoutItsLeaseIsElected(t *testing.T) {
	t.Parallel()
	admin := follow(t)
	revokeAllLeases(t, admin)
	waitForView(t, admin)
}

func TestFollowerStops(t *testing.T) {
	t.Parallel()
	follow(t) // it has to end with the test
}

// follow runs the election behind another leader.
func follow(t *testing.T) (admin *myetcd.Client) {
	t.Helper()
	addr := closedPort(t)
	startEtcd(t, addr)
	admin = connect(t, addr)
	other, err := concurrency.NewSession(admin.Raw())
	if err != nil {
		t.Fatal(err)
	}
	if err := concurrency.NewElection(other, "/cp/leader").Campaign(context.Background(), "other"); err != nil {
		t.Fatal(err)
	}
	elect(t, connect(t, addr))
	for n := int64(0); n < 2; time.Sleep(20 * time.Millisecond) {
		got, err := admin.Raw().Get(context.Background(), "/cp/leader/", clientv3.WithPrefix(), clientv3.WithCountOnly())
		if err != nil {
			t.Fatal(err)
		}
		n = got.Count
	}
	return admin
}

// The operator does this while the control plane is at work already: see
// etcd_access.go there.
func TestGoesOnWhenAccessControlIsTurnedOn(t *testing.T) {
	t.Parallel()
	addr, dir, ctx := closedPort(t), t.TempDir(), context.Background()
	etcd := startEtcdIn(t, addr, dir)
	defer func() { etcd.Close() }()

	password := t.TempDir() + "/password"
	if err := os.WriteFile(password, []byte("secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	cli, err := dialEtcdWithRetry(ctx, myetcd.Config{Endpoints: []string{addr},
		Username: "control-plane", PasswordFile: password})
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()
	elect(t, cli)
	root, err := clientv3.New(clientv3.Config{Endpoints: []string{addr}, DialTimeout: 5 * time.Second,
		Username: "root", Password: "root"})
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	do := func(_ any, err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	admin := connect(t, addr)
	waitForView(t, admin)

	for user, pw := range map[string]string{"root": "root", "control-plane": "secret"} {
		do(root.RoleAdd(ctx, user))
		do(root.UserAdd(ctx, user, pw))
		do(root.UserGrantRole(ctx, user, user))
	}
	for prefix, kind := range map[string]clientv3.PermissionType{
		"/kvcache/":         clientv3.PermissionType(clientv3.PermRead),
		"/kvcache/nodes/":   clientv3.PermissionType(clientv3.PermReadWrite),
		"/kvcache/cluster/": clientv3.PermissionType(clientv3.PermReadWrite),
		"/cp/leader/":       clientv3.PermissionType(clientv3.PermReadWrite),
	} {
		do(root.RoleGrantPermission(ctx, "control-plane", prefix, clientv3.GetPrefixRangeEnd(prefix), kind))
	}
	do(root.AuthEnable(ctx))
	if _, err := admin.Get(ctx, membership.ViewKey); err == nil {
		t.Fatal("anyone can still read")
	}
	do(root.Put(ctx, "/kvcache/nodes/n1", `{"node_id":"n1"}`))
	waitForView(t, cli, `"n1"`)
	leases, err := root.Leases(ctx)
	do(leases, err)
	for _, l := range leases.Leases {
		do(root.Revoke(ctx, l.ID))
	}
	do(root.Delete(ctx, "\x00", clientv3.WithFromKey()))
	do(root.Put(ctx, "/kvcache/nodes/n2", `{"node_id":"n2"}`))
	waitForView(t, cli, `"n2"`)

	// etcd forgets who has logged in.
	etcd.Close()
	etcd = startEtcdIn(t, addr, dir)
	do(root.Put(ctx, "/kvcache/nodes/n3", `{"node_id":"n3"}`))
	waitForView(t, cli, `"n3"`)
}
