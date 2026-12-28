package consul

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/hashicorp/consul/api"
)

type fakeConsulServer struct {
	mu           sync.Mutex
	index        uint64
	services     map[string]*api.AgentServiceRegistration
	ttlUpdates   atomic.Int32
	deregistered atomic.Int32
	notify       chan struct{}
}

func newFakeConsulServer() *fakeConsulServer {
	return &fakeConsulServer{
		index:    1,
		services: make(map[string]*api.AgentServiceRegistration),
		notify:   make(chan struct{}),
	}
}

func (f *fakeConsulServer) bumpLocked() {
	f.index++
	close(f.notify)
	f.notify = make(chan struct{})
}

func (f *fakeConsulServer) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/status/leader", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`"127.0.0.1:8300"`))
	})
	mux.HandleFunc("/v1/agent/service/register", func(w http.ResponseWriter, r *http.Request) {
		var reg api.AgentServiceRegistration
		if err := json.NewDecoder(r.Body).Decode(&reg); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		f.mu.Lock()
		f.services[reg.ID] = &reg
		f.bumpLocked()
		f.mu.Unlock()
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/agent/service/deregister/", func(w http.ResponseWriter, r *http.Request) {
		id := strings.TrimPrefix(r.URL.Path, "/v1/agent/service/deregister/")
		f.mu.Lock()
		delete(f.services, id)
		f.bumpLocked()
		f.mu.Unlock()
		f.deregistered.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/agent/check/update/", func(w http.ResponseWriter, _ *http.Request) {
		f.ttlUpdates.Add(1)
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/v1/health/service/", func(w http.ResponseWriter, r *http.Request) {
		svcName := strings.TrimPrefix(r.URL.Path, "/v1/health/service/")
		waitIdx, _ := strconv.ParseUint(r.URL.Query().Get("index"), 10, 64)

		for {
			f.mu.Lock()
			curIdx := f.index
			ch := f.notify
			if waitIdx == 0 || curIdx > waitIdx {
				var entries []*api.ServiceEntry
				for _, reg := range f.services {
					if reg.Name != svcName {
						continue
					}
					entries = append(entries, &api.ServiceEntry{
						Node: &api.Node{Node: "node1", Address: reg.Address},
						Service: &api.AgentService{
							ID:      reg.ID,
							Service: reg.Name,
							Address: reg.Address,
							Port:    reg.Port,
							Tags:    reg.Tags,
							Meta:    reg.Meta,
							Weights: api.AgentWeights{Passing: reg.Weights.Passing, Warning: 1},
						},
						Checks: api.HealthChecks{{Status: api.HealthPassing}},
					})
				}
				f.mu.Unlock()
				w.Header().Set("X-Consul-Index", strconv.FormatUint(curIdx, 10))
				_ = json.NewEncoder(w).Encode(entries)
				return
			}
			f.mu.Unlock()

			select {
			case <-r.Context().Done():
				return
			case <-ch:
			}
		}
	})
	return mux
}

func TestConsulRegisterHeartbeatDiscoverWatchAndConcurrentClose(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New(Config{}) succeeded, want error")
	}

	fake := newFakeConsulServer()
	ts := httptest.NewServer(fake.handler())
	defer ts.Close()

	b, err := New(Config{
		Address:  strings.TrimPrefix(ts.URL, "http://"),
		Scheme:   "http",
		TTL:      100 * time.Millisecond,
		WaitTime: 2 * time.Second,
	})
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	w, err := b.Watch(ctx, "orders.Svc")
	if err != nil {
		t.Fatal(err)
	}

	initSnap, err := w.Next(ctx)
	if err != nil || len(initSnap) != 0 {
		t.Fatalf("initial snap = %+v, err=%v", initSnap, err)
	}

	reg, err := b.Register(ctx, naming.Instance{
		ServiceName: "orders.Svc",
		Address:     "10.0.2.10:9000",
		Version:     "v2.0.0",
		Env:         "prod",
		Weight:      75,
		Tags:        []string{"canary"},
		Metadata:    map[string]string{"zone": "cn-east-1a"},
	})
	if err != nil {
		t.Fatal(err)
	}

	afterReg, err := w.Next(ctx)
	if err != nil || len(afterReg) != 1 {
		t.Fatalf("after register snap = %+v, err=%v", afterReg, err)
	}
	got := afterReg[0]
	if got.Address != "10.0.2.10:9000" || got.Weight != 75 || got.Version != "v2.0.0" || got.Env != "prod" || got.Metadata["zone"] != "cn-east-1a" {
		t.Fatalf("discovered instance = %+v", got)
	}

	// 验证 TTL 心跳续期被触发
	deadline := time.Now().Add(2 * time.Second)
	for fake.ttlUpdates.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(20 * time.Millisecond)
	}
	if fake.ttlUpdates.Load() == 0 {
		t.Fatal("expected at least one Consul TTL heartbeat update")
	}

	if err := reg.Deregister(ctx); err != nil {
		t.Fatal(err)
	}
	afterDereg, err := w.Next(ctx)
	if err != nil || len(afterDereg) != 0 {
		t.Fatalf("after deregister snap = %+v, err=%v", afterDereg, err)
	}
	if fake.deregistered.Load() != 1 {
		t.Fatalf("deregistered count = %d, want 1", fake.deregistered.Load())
	}

	// 并发重复 Close 不得死锁或竞态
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
}

func TestConsulAuditHardeningIDValidationEmptyHostAndPostDeregisterUpdate(t *testing.T) {
	srv := newFakeConsulServer()
	ts := httptest.NewServer(srv.handler())
	defer ts.Close()

	b, err := New(Config{
		Address:  strings.TrimPrefix(ts.URL, "http://"),
		TTL:      100 * time.Millisecond,
		WaitTime: 200 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()

	// 防路径穿越 ID
	if _, err := b.Register(context.Background(), naming.Instance{
		ID:          "../../reload",
		ServiceName: "orders",
		Address:     "10.0.0.1:9000",
	}); err == nil {
		t.Fatal("expected path traversal instance ID to be rejected")
	}
	// 防空 host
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
	if err := reg.Update(context.Background(), naming.Instance{Weight: 80}); err == nil {
		t.Fatal("expected Update after Deregister to fail")
	}
}
