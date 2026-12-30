//go:build integration

package main

import (
	"context"
	"net/url"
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
		cli, err := dialEtcdWithRetry(ctx, addr, "", "", "")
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
	client := url.URL{Scheme: "http", Host: addr}
	peer := url.URL{Scheme: "http", Host: "127.0.0.1:0"}
	cfg := embed.NewConfig()
	cfg.Dir = t.TempDir()
	cfg.ListenClientUrls, cfg.AdvertiseClientUrls = []url.URL{client}, []url.URL{client}
	cfg.ListenPeerUrls, cfg.AdvertisePeerUrls = []url.URL{peer}, []url.URL{peer}
	cfg.InitialCluster = "default=" + peer.String()
	cfg.LogLevel = "error"
	e, err := embed.StartEtcd(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(e.Close)
	<-e.Server.ReadyNotify()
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

func waitForView(t *testing.T, cli *myetcd.Client) {
	t.Helper()
	for end := time.Now().Add(15 * time.Second); time.Now().Before(end); time.Sleep(50 * time.Millisecond) {
		if v, err := cli.Get(context.Background(), membership.ViewKey); err == nil && v != nil {
			return
		}
	}
	t.Fatal("nobody publishes the view")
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
