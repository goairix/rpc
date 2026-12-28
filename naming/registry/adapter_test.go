package registry

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	base "github.com/goairix/registry"
	"github.com/goairix/rpc/naming"
)

type fakeBaseBackend struct {
	mu        sync.Mutex
	inst      base.Instance
	onChg     func(base.Instance)
	revoked   bool
	updateErr error
	updates   chan base.Snapshot
	subClosed bool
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
	defer f.mu.Unlock()
	if f.updateErr != nil {
		return f.updateErr
	}
	f.inst = inst.Clone()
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
		onClose: func() {
			f.mu.Lock()
			f.subClosed = true
			f.mu.Unlock()
		},
	}, nil
}

type fakeSub struct {
	initial base.Snapshot
	updates chan base.Snapshot
	onClose func()
}

func (s *fakeSub) Initial() base.Snapshot        { return s.initial }
func (s *fakeSub) Updates() <-chan base.Snapshot { return s.updates }
func (s *fakeSub) Close() {
	if s.onClose != nil {
		s.onClose()
	}
}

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

func TestRegistryAdapterValidationAndUpdateSemantics(t *testing.T) {
	fb := &fakeBaseBackend{}
	registrar := NewRegistrar(fb, "prod")

	if _, err := registrar.Register(context.Background(), naming.Instance{
		ServiceName: "../invalid",
		Address:     "10.0.4.1:9000",
	}); err == nil {
		t.Fatal("expected invalid service name to fail")
	}
	if _, err := registrar.Register(context.Background(), naming.Instance{
		ServiceName: "orders.Svc",
	}); err == nil {
		t.Fatal("expected empty address to fail")
	}

	// 未传 ID 和 RegisterTime 时应自动补齐，确保底层后端（如 goairix/registry/backend/etcd）校验通过
	autoReg, err := registrar.Register(context.Background(), naming.Instance{
		ServiceName: "orders.AutoID",
		Address:     "10.0.4.2:9000",
	})
	if err != nil {
		t.Fatalf("Register with empty ID failed: %v", err)
	}
	autoInst := autoReg.Instance()
	if autoInst.ID == "" || autoInst.RegisterTime == 0 || autoInst.Weight != naming.DefaultWeight || autoInst.Status != naming.StatusUp {
		t.Fatalf("auto-populated instance invalid: %+v", autoInst)
	}

	regTime := time.Now().Unix()
	reg, err := registrar.Register(context.Background(), naming.Instance{
		ID:           "id-fixed",
		ServiceName:  "orders.Svc",
		Address:      "10.0.4.1:9000",
		Weight:       80,
		Status:       naming.StatusUp,
		RegisterTime: regTime,
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// 底层 Update 失败时不应污染本地缓存
	fb.updateErr = errors.New("backend unavailable")
	if err := reg.Update(context.Background(), naming.Instance{Weight: 10}); err == nil {
		t.Fatal("expected Update error")
	}
	if got := reg.Instance().Weight; got != 80 {
		t.Fatalf("cached Weight = %d after failed Update, want 80", got)
	}

	// Update 成功时应保留不可变身份字段
	fb.updateErr = nil
	if err := reg.Update(context.Background(), naming.Instance{
		ID:           "tampered-id",
		ServiceName:  "tampered.Svc",
		Address:      "1.2.3.4:9999",
		RegisterTime: 1,
		Weight:       30,
		Status:       naming.StatusStopping,
	}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	got := reg.Instance()
	if got.ID != "id-fixed" || got.ServiceName != "orders.Svc" || got.Address != "10.0.4.1:9000" || got.RegisterTime != regTime {
		t.Fatalf("immutable identity mutated: %+v", got)
	}
	if got.Weight != 30 || got.Status != naming.StatusStopping {
		t.Fatalf("mutable fields not updated: %+v", got)
	}
}

func TestRegistryDiscoveryCloseCancelsWatchers(t *testing.T) {
	fb := &fakeBaseBackend{
		inst: base.Instance{
			Scope:   base.Scope{Namespace: "prod", Protocol: base.GRPC, Name: "orders.Svc"},
			ID:      "id-1",
			Address: "10.0.4.1:9000",
			Status:  "up",
			Weight:  100,
		},
	}
	discovery := NewDiscovery(fb, "prod")

	w, err := discovery.Watch(context.Background(), "orders.Svc")
	if err != nil {
		t.Fatalf("Watch failed: %v", err)
	}
	if err := discovery.Close(); err != nil {
		t.Fatalf("Close failed: %v", err)
	}
	if !fb.subClosed {
		t.Fatal("expected discovery.Close to close active subscription")
	}
	// Close 之后即使 initialPending 尚未消费，Next 也必须立刻返回错误而不是过期的初始快照
	if _, err := w.Next(context.Background()); err == nil {
		t.Fatal("expected Next to fail after discovery.Close")
	}
	if _, err := discovery.GetInstances(context.Background(), "orders.Svc"); err == nil {
		t.Fatal("expected GetInstances to fail after Close")
	}
	if _, err := discovery.Watch(context.Background(), "orders.Svc"); err == nil {
		t.Fatal("expected Watch to fail after Close")
	}
}

func TestRegistryAdapterPreservesStatusAndTracksClose(t *testing.T) {
	fb := &fakeBaseBackend{}
	registrar := NewRegistrar(fb, "prod")

	reg, err := registrar.Register(context.Background(), naming.Instance{
		ServiceName: "orders.Svc",
		Address:     "10.0.4.1:9000",
		Status:      naming.StatusStopping,
		Weight:      50,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Update 传空 Status 时必须保留原有 StatusStopping，不得翻回 StatusUp
	if err := reg.Update(context.Background(), naming.Instance{Weight: 25}); err != nil {
		t.Fatalf("Update failed: %v", err)
	}
	if got := reg.Instance(); got.Status != naming.StatusStopping || got.Weight != 25 {
		t.Fatalf("after empty-status Update: got %+v, want StatusStopping & weight 25", got)
	}

	// registrar.Close() 必须撤销所有活跃注册并拒绝后续 Register
	if err := registrar.Close(); err != nil {
		t.Fatalf("registrar.Close failed: %v", err)
	}
	if !fb.revoked {
		t.Fatal("expected registrar.Close to revoke active registration")
	}
	if err := reg.Update(context.Background(), naming.Instance{Weight: 10}); err == nil {
		t.Fatal("expected Update after registrar.Close to fail")
	}
	if _, err := registrar.Register(context.Background(), naming.Instance{
		ServiceName: "orders.New",
		Address:     "10.0.4.2:9000",
	}); err == nil {
		t.Fatal("expected Register after Close to fail")
	}
}
