//go:build integration

package main

import (
	"context"
	"net/url"
	"testing"
	"time"

	"go.etcd.io/etcd/server/v3/embed"
)

func TestConnectsOnceEtcdComesUp(t *testing.T) {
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
	defer e.Close()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
