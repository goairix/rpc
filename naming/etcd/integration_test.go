package etcd

import (
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
)

func TestEtcdBackendLifecycleIntegration(t *testing.T) {
	ep := os.Getenv("ETCD_INTEGRATION_ENDPOINT")
	if ep == "" {
		t.Skip("ETCD_INTEGRATION_ENDPOINT is not set")
	}

	ns := fmt.Sprintf("ga-etcd-int-%d", time.Now().UnixNano())
	b, err := New(Config{
		Endpoints:   []string{ep},
		Namespace:   ns,
		DialTimeout: 2 * time.Second,
		LeaseTTL:    2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	w, err := b.Watch(ctx, "orders.Service")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	initSnap, err := w.Next(ctx)
	if err != nil || len(initSnap) != 0 {
		t.Fatalf("initial snap = %+v, err=%v", initSnap, err)
	}

	reg, err := b.Register(ctx, naming.Instance{
		ServiceName: "orders.Service",
		Address:     "10.0.1.10:9000",
		Weight:      80,
		Status:      naming.StatusUp,
	})
	if err != nil {
		t.Fatal(err)
	}

	afterReg, err := w.Next(ctx)
	if err != nil || len(afterReg) != 1 || afterReg[0].Address != "10.0.1.10:9000" {
		t.Fatalf("after register snap = %+v, err=%v", afterReg, err)
	}

	if err := reg.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	afterDereg, err := w.Next(ctx)
	if err != nil || len(afterDereg) != 0 {
		t.Fatalf("after deregister snap = %+v, err=%v", afterDereg, err)
	}
}
