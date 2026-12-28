package naming

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/rpc/endpoint"
	grpcResolver "google.golang.org/grpc/resolver"
)

type fakeWatcher struct {
	ch        chan []Instance
	errCh     chan error
	closeOnce sync.Once
	closed    chan struct{}
}

func newFakeWatcher() *fakeWatcher {
	return &fakeWatcher{
		ch:     make(chan []Instance, 8),
		errCh:  make(chan error, 1),
		closed: make(chan struct{}),
	}
}

func (w *fakeWatcher) Next(ctx context.Context) ([]Instance, error) {
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.closed:
		return nil, errors.New("watcher closed")
	case insts := <-w.ch:
		return insts, nil
	case err := <-w.errCh:
		return nil, err
	}
}

func (w *fakeWatcher) Close() error {
	w.closeOnce.Do(func() { close(w.closed) })
	return nil
}

type fakeDiscovery struct {
	mu          sync.Mutex
	snapshots   map[string][]Instance
	watchers    []*fakeWatcher
	watchCalls  atomic.Int32
	watchErrCnt atomic.Int32
}

func (d *fakeDiscovery) GetInstances(_ context.Context, serviceName string) ([]Instance, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	src := d.snapshots[serviceName]
	out := make([]Instance, len(src))
	for i, inst := range src {
		out[i] = inst.Clone()
	}
	return out, nil
}

func (d *fakeDiscovery) Watch(_ context.Context, _ string) (Watcher, error) {
	call := d.watchCalls.Add(1)
	if call <= d.watchErrCnt.Load() {
		return nil, errors.New("temporary watch failure")
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if len(d.watchers) == 0 {
		return newFakeWatcher(), nil
	}
	w := d.watchers[0]
	d.watchers = d.watchers[1:]
	return w, nil
}

func (d *fakeDiscovery) Close() error { return nil }

type recordingCC struct {
	grpcResolver.ClientConn
	mu      sync.Mutex
	states  []grpcResolver.State
	errs    []error
	updated chan struct{}
}

func newRecordingCC() *recordingCC {
	return &recordingCC{updated: make(chan struct{}, 16)}
}

func (c *recordingCC) UpdateState(s grpcResolver.State) error {
	c.mu.Lock()
	c.states = append(c.states, s)
	c.mu.Unlock()
	select {
	case c.updated <- struct{}{}:
	default:
	}
	return nil
}

func (c *recordingCC) ReportError(err error) {
	c.mu.Lock()
	c.errs = append(c.errs, err)
	c.mu.Unlock()
}

func (c *recordingCC) latestState() grpcResolver.State {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.states) == 0 {
		return grpcResolver.State{}
	}
	return c.states[len(c.states)-1]
}

func (c *recordingCC) stateCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.states)
}

func TestNewResolverBuilderValidation(t *testing.T) {
	if _, err := NewResolverBuilder(nil); err == nil {
		t.Fatal("NewResolverBuilder(nil) succeeded, want error")
	}
	b, err := NewResolverBuilder(&fakeDiscovery{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Build(grpcResolver.Target{URL: url.URL{Path: "/a/b"}}, newRecordingCC(), grpcResolver.BuildOptions{}); err == nil {
		t.Fatal("Build accepted invalid service name with slash")
	}
}

func TestResolverFiltersDedupSortWeightsAndEmptyEndpoints(t *testing.T) {
	w := newFakeWatcher()
	disc := &fakeDiscovery{watchers: []*fakeWatcher{w}}
	b, err := NewResolverBuilder(
		disc,
		WithFilter(FilterByEnv("prod"), FilterByVersion("v2"), FilterByTags("canary")),
		WithResyncInterval(0),
	)
	if err != nil {
		t.Fatal(err)
	}
	cc := newRecordingCC()
	r, err := b.Build(grpcResolver.Target{URL: url.URL{Scheme: b.Scheme(), Path: "/users.Svc"}}, cc, grpcResolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	// 同地址滚动重启双实例 + 不匹配 env/version/tag/status 的实例
	w.ch <- []Instance{
		{ID: "old", ServiceName: "users.Svc", Address: "10.0.0.2:9000", Env: "prod", Version: "v2", Tags: []string{"canary"}, Metadata: map[string]string{"lane": "old"}, Weight: 10, Status: StatusUp, RegisterTime: 100},
		{ID: "new", ServiceName: "users.Svc", Address: "10.0.0.2:9000", Env: "prod", Version: "v2", Tags: []string{"canary"}, Metadata: map[string]string{"lane": "blue"}, Weight: 80, Status: StatusUp, RegisterTime: 200},
		{ID: "a", ServiceName: "users.Svc", Address: "10.0.0.1:9000", Env: "prod", Version: "v2", Tags: []string{"canary", "az1"}, Metadata: map[string]string{"zone": "az1"}, Weight: 40, Status: StatusUp, RegisterTime: 150},
		{ID: "down", ServiceName: "users.Svc", Address: "10.0.0.3:9000", Env: "prod", Version: "v2", Tags: []string{"canary"}, Weight: 50, Status: StatusDown},
		{ID: "staging", ServiceName: "users.Svc", Address: "10.0.0.4:9000", Env: "staging", Version: "v2", Tags: []string{"canary"}, Weight: 50, Status: StatusUp},
	}

	select {
	case <-cc.updated:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for initial state")
	}
	st := cc.latestState()
	if len(st.Endpoints) != 2 {
		t.Fatalf("endpoints len = %d, want 2: %+v", len(st.Endpoints), st.Endpoints)
	}
	if st.Endpoints[0].Addresses[0].Addr != "10.0.0.1:9000" || endpoint.GetWeightFromEndpoint(st.Endpoints[0]) != 40 {
		t.Fatalf("ep[0] = %+v (weight=%d)", st.Endpoints[0], endpoint.GetWeightFromEndpoint(st.Endpoints[0]))
	}
	if meta0, ok := endpoint.GetMetadataFromEndpoint(st.Endpoints[0]); !ok || meta0.ID != "a" || meta0.Properties["zone"] != "az1" || meta0.Weight != 40 {
		t.Fatalf("ep[0] metadata = %+v, ok=%v", meta0, ok)
	}
	if st.Endpoints[1].Addresses[0].Addr != "10.0.0.2:9000" || endpoint.GetWeightFromEndpoint(st.Endpoints[1]) != 80 {
		t.Fatalf("ep[1] = %+v (weight=%d), want new instance weight 80", st.Endpoints[1], endpoint.GetWeightFromEndpoint(st.Endpoints[1]))
	}
	if meta1, ok := endpoint.GetMetadataFromEndpoint(st.Endpoints[1]); !ok || meta1.ID != "new" || meta1.Properties["lane"] != "blue" || meta1.Version != "v2" {
		t.Fatalf("ep[1] metadata = %+v, ok=%v", meta1, ok)
	}

	// 全下线必须发送显式非 nil 空切片
	w.ch <- []Instance{}
	select {
	case <-cc.updated:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for empty state")
	}
	empty := cc.latestState()
	if empty.Endpoints == nil || len(empty.Endpoints) != 0 {
		t.Fatalf("empty endpoints = %#v, want explicit non-nil empty slice", empty.Endpoints)
	}
}

func TestResolverReconnectsAfterWatchError(t *testing.T) {
	w1 := newFakeWatcher()
	w2 := newFakeWatcher()
	disc := &fakeDiscovery{watchers: []*fakeWatcher{w1, w2}}
	b, err := NewResolverBuilder(disc, WithResyncInterval(0))
	if err != nil {
		t.Fatal(err)
	}
	cc := newRecordingCC()
	r, err := b.Build(grpcResolver.Target{URL: url.URL{Scheme: b.Scheme(), Path: "/users.Svc"}}, cc, grpcResolver.BuildOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	w1.errCh <- errors.New("stream reset")
	w2.ch <- []Instance{{ID: "1", Address: "10.0.0.9:9000", Weight: 100, Status: StatusUp}}

	select {
	case <-cc.updated:
	case <-time.After(2 * time.Second):
		t.Fatal("resolver did not reconnect after watch error")
	}
	if got := cc.latestState().Endpoints[0].Addresses[0].Addr; got != "10.0.0.9:9000" {
		t.Fatalf("reconnected addr = %q, want 10.0.0.9:9000", got)
	}
	if disc.watchCalls.Load() < 2 {
		t.Fatalf("watchCalls = %d, want >= 2", disc.watchCalls.Load())
	}
}
