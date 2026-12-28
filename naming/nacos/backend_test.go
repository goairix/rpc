package nacos

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

type fakeNamingClient struct {
	mu           sync.Mutex
	instances    map[string][]model.Instance
	subscribers  map[string][]*vo.SubscribeParam
	unsubscribes atomic.Int32
	closed       atomic.Int32
}

func newFakeNamingClient() *fakeNamingClient {
	return &fakeNamingClient{
		instances:   make(map[string][]model.Instance),
		subscribers: make(map[string][]*vo.SubscribeParam),
	}
}

func (f *fakeNamingClient) notifyLocked(svc string) {
	list := append([]model.Instance(nil), f.instances[svc]...)
	subs := append([]*vo.SubscribeParam(nil), f.subscribers[svc]...)
	go func() {
		for _, sub := range subs {
			if sub.SubscribeCallback != nil {
				sub.SubscribeCallback(list, nil)
			}
		}
	}()
}

func (f *fakeNamingClient) RegisterInstance(p vo.RegisterInstanceParam) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	inst := model.Instance{
		InstanceId:  p.Ip + "#" + p.ServiceName,
		Ip:          p.Ip,
		Port:        p.Port,
		Weight:      p.Weight,
		Enable:      p.Enable,
		Healthy:     p.Healthy,
		Ephemeral:   p.Ephemeral,
		Metadata:    p.Metadata,
		ClusterName: p.ClusterName,
		ServiceName: p.ServiceName,
	}
	list := f.instances[p.ServiceName]
	replaced := false
	for i := range list {
		if list[i].Ip == p.Ip && list[i].Port == p.Port {
			list[i] = inst
			replaced = true
			break
		}
	}
	if !replaced {
		list = append(list, inst)
	}
	f.instances[p.ServiceName] = list
	f.notifyLocked(p.ServiceName)
	return true, nil
}

func (f *fakeNamingClient) DeregisterInstance(p vo.DeregisterInstanceParam) (bool, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	list := f.instances[p.ServiceName]
	filtered := make([]model.Instance, 0, len(list))
	for _, item := range list {
		if item.Ip == p.Ip && item.Port == p.Port {
			continue
		}
		filtered = append(filtered, item)
	}
	f.instances[p.ServiceName] = filtered
	f.notifyLocked(p.ServiceName)
	return true, nil
}

func (f *fakeNamingClient) SelectInstances(p vo.SelectInstancesParam) ([]model.Instance, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]model.Instance(nil), f.instances[p.ServiceName]...), nil
}

func (f *fakeNamingClient) Subscribe(p *vo.SubscribeParam) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.subscribers[p.ServiceName] = append(f.subscribers[p.ServiceName], p)
	return nil
}

func (f *fakeNamingClient) Unsubscribe(p *vo.SubscribeParam) error {
	f.unsubscribes.Add(1)
	f.mu.Lock()
	defer f.mu.Unlock()
	subs := f.subscribers[p.ServiceName]
	next := make([]*vo.SubscribeParam, 0, len(subs))
	for _, s := range subs {
		if s != p {
			next = append(next, s)
		}
	}
	f.subscribers[p.ServiceName] = next
	return nil
}

func (f *fakeNamingClient) CloseClient() { f.closed.Add(1) }

func TestNewRejectsEmptyServers(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New(Config{}) succeeded, want error")
	}
}

func TestNacosRegisterUpdateWatchAndConcurrentClose(t *testing.T) {
	cli := newFakeNamingClient()
	b := newWithClient(cli, "DEFAULT_GROUP", "DEFAULT", nil)

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	w, err := b.Watch(ctx, "payments.Svc")
	if err != nil {
		t.Fatal(err)
	}
	initSnap, err := w.Next(ctx)
	if err != nil || len(initSnap) != 0 {
		t.Fatalf("initSnap = %+v, err=%v", initSnap, err)
	}

	reg, err := b.Register(ctx, naming.Instance{
		ServiceName: "payments.Svc",
		Address:     "10.0.3.10:9000",
		Version:     "v1.2.0",
		Env:         "prod",
		Weight:      60,
		Tags:        []string{"canary", "sh"},
		Metadata:    map[string]string{"owner": "pay"},
	})
	if err != nil {
		t.Fatal(err)
	}

	afterReg, err := w.Next(ctx)
	if err != nil || len(afterReg) != 1 {
		t.Fatalf("afterReg = %+v, err=%v", afterReg, err)
	}
	got := afterReg[0]
	if got.Address != "10.0.3.10:9000" || got.Weight != 60 || got.Version != "v1.2.0" || got.Env != "prod" || len(got.Tags) != 2 || got.Metadata["owner"] != "pay" {
		t.Fatalf("discovered = %+v", got)
	}

	// Update weight
	upd := reg.Instance()
	upd.Weight = 120
	if err := reg.Update(ctx, upd); err != nil {
		t.Fatal(err)
	}
	afterUpd, err := w.Next(ctx)
	if err != nil || len(afterUpd) != 1 || afterUpd[0].Weight != 120 {
		t.Fatalf("afterUpd = %+v, err=%v", afterUpd, err)
	}

	if err := reg.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	afterDereg, err := w.Next(ctx)
	if err != nil || len(afterDereg) != 0 {
		t.Fatalf("afterDereg = %+v, err=%v", afterDereg, err)
	}

	// 并发重复 Close 不得竞态
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = w.Close()
			_ = b.Close()
		}()
	}
	wg.Wait()
	if cli.unsubscribes.Load() != 1 || cli.closed.Load() != 1 {
		t.Fatalf("unsubscribes=%d closed=%d, want 1, 1", cli.unsubscribes.Load(), cli.closed.Load())
	}
}

func TestNacosSubscribeEmptyErrorEmitsEmptySnapshot(t *testing.T) {
	cli := newFakeNamingClient()
	b := newWithClient(cli, "DEFAULT_GROUP", "DEFAULT", nil)
	defer b.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	w, err := b.Watch(ctx, "payments.Svc")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()
	_, _ = w.Next(ctx) // initial

	// 模拟 Nacos SDK 全实例下线时以 error("hosts is empty") 通知回调
	cli.mu.Lock()
	sub := cli.subscribers["payments.Svc"][0]
	cli.mu.Unlock()
	sub.SubscribeCallback(nil, errors.New("hosts is empty"))

	snap, err := w.Next(ctx)
	if err != nil {
		t.Fatalf("Next err = %v", err)
	}
	if snap == nil || len(snap) != 0 {
		t.Fatalf("snap = %#v, want empty non-nil slice", snap)
	}
}

func TestNacosAuditHardeningEmptyErrorPrecisionAndPostDeregisterUpdate(t *testing.T) {
	if isEmptyInstanceListError(errors.New("request server return empty")) {
		t.Fatal("network error 'request server return empty' must not be treated as empty instance list")
	}
	if !isEmptyInstanceListError(errors.New("instance list is empty!")) || !isEmptyInstanceListError(errors.New("hosts is empty")) {
		t.Fatal("expected legitimate empty list messages to match")
	}

	fc := newFakeNamingClient()
	b := newWithClient(fc, "DEFAULT_GROUP", "DEFAULT", nil)
	defer b.Close()

	if _, err := b.Register(context.Background(), naming.Instance{
		ServiceName: "orders",
		Address:     ":9000",
	}); err == nil {
		t.Fatal("expected empty host address to be rejected")
	}

	reg, err := b.Register(context.Background(), naming.Instance{
		ServiceName: "orders",
		Address:     "10.0.0.1:9000",
		Weight:      60,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := reg.Deregister(context.Background()); err != nil {
		t.Fatal(err)
	}
	if err := reg.Update(context.Background(), naming.Instance{Weight: 90}); !errors.Is(err, ErrBackendClosed) {
		t.Fatalf("Update after Deregister = %v, want ErrBackendClosed", err)
	}
}
