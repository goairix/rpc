package registry

import (
	"context"
	"sync"
	"testing"
	"time"

	base "github.com/goairix/registry"
	"github.com/goairix/rpc/naming"
)

type fakeBaseBackend struct {
	mu      sync.Mutex
	inst    base.Instance
	onChg   func(base.Instance)
	revoked bool
	updates chan base.Snapshot
}

func (f *fakeBaseBackend) Register(_ context.Context, inst base.Instance, opts ...base.RegisterOption) (base.Registration, error) {
	var ro base.RegisterOptions
	for _, o := range opts {
		o(&ro)
	}
	f.mu.Lock()
	f.inst = inst.Clone()
	f.onChg = ro.OnChange
	f.mu.Unlock()
	return f, nil
}

func (f *fakeBaseBackend) Update(_ context.Context, inst base.Instance) error {
	f.mu.Lock()
	f.inst = inst.Clone()
	f.mu.Unlock()
	return nil
}

func (f *fakeBaseBackend) Stop() {}

func (f *fakeBaseBackend) Revoke(_ context.Context) error {
	f.mu.Lock()
	f.revoked = true
	f.mu.Unlock()
	return nil
}

func (f *fakeBaseBackend) Subscribe(_ context.Context, scope base.Scope) (base.Subscription, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updates = make(chan base.Snapshot, 2)
	return &fakeSub{
		initial: base.Snapshot{Instances: []base.Instance{f.inst.Clone()}},
		updates: f.updates,
	}, nil
}

type fakeSub struct {
	initial base.Snapshot
	updates chan base.Snapshot
}

func (s *fakeSub) Initial() base.Snapshot        { return s.initial }
func (s *fakeSub) Updates() <-chan base.Snapshot { return s.updates }
func (s *fakeSub) Close()                        {}

func TestRegistryAdapterRoundTrip(t *testing.T) {
	fb := &fakeBaseBackend{}
	registrar := NewRegistrar(fb, "prod")
	discovery := NewDiscovery(fb, "prod")

	changed := make(chan naming.Instance, 1)
	reg, err := registrar.Register(context.Background(), naming.Instance{
		ID:          "id-1",
		ServiceName: "orders.Svc",
		Address:     "10.0.4.1:9000",
		Version:     "v1.0.0",
		Env:         "prod",
		Weight:      90,
		Status:      naming.StatusUp,
		Tags:        []string{"canary"},
		Metadata:    map[string]string{"zone": "az1"},
	}, naming.WithOnChange(func(inst naming.Instance) {
		changed <- inst
	}))
	if err != nil {
		t.Fatal(err)
	}

	// 验证 Watch 初始快照 + 后续增量更新
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	w, err := discovery.Watch(ctx, "orders.Svc")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	snap1, err := w.Next(ctx)
	if err != nil || len(snap1) != 1 || snap1[0].Weight != 90 || snap1[0].Metadata["zone"] != "az1" {
		t.Fatalf("snap1 = %+v, err=%v", snap1, err)
	}

	fb.updates <- base.Snapshot{Instances: []base.Instance{{
		Scope:   base.Scope{Namespace: "prod", Protocol: base.GRPC, Name: "orders.Svc"},
		ID:      "id-2",
		Address: "10.0.4.2:9000",
		Status:  "up",
		Weight:  50,
	}}}
	snap2, err := w.Next(ctx)
	if err != nil || len(snap2) != 1 || snap2[0].Address != "10.0.4.2:9000" {
		t.Fatalf("snap2 = %+v, err=%v", snap2, err)
	}

	fb.onChg(base.Instance{Scope: base.Scope{Name: "orders.Svc"}, ID: "id-1", Weight: 40, Status: "up"})
	gotChanged := <-changed
	if gotChanged.Weight != 40 {
		t.Fatalf("onChange weight = %d, want 40", gotChanged.Weight)
	}

	if err := reg.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	if !fb.revoked {
		t.Fatal("expected Revoke to be called on Deregister")
	}
}
