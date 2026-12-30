package main

import (
	"context"
	"net"
	"testing"
	"time"

	myetcd "github.com/Stephen-Pu/kvcache/control-plane/internal/etcd"
)

// closedPort returns an address on which nothing listens.
func closedPort(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	return ln.Addr().String()
}

// /readyz and kv_cp_etcd_connected follow from this call.
func TestAnEtcdThatDoesNotAnswerIsNotConnected(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	cli, err := dialEtcdWithRetry(ctx, myetcd.Config{Endpoints: []string{closedPort(t)}})
	if err == nil {
		cli.Close()
		t.Fatal("connected to an etcd that is not there")
	}
}
