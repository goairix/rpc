package etcd

import (
	"context"
	"encoding/json"
	"sync"
	"testing"
	"time"

	"github.com/goairix/rpc/config"
	"github.com/goairix/rpc/metadata"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"

	"google.golang.org/grpc/codes"
	grpcResolver "google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

type fakeResolverClient struct {
	mu sync.Mutex

	watchChannels  []clientv3.WatchChan
	watchCalls     int
	watchContexts  []context.Context
	watchRevisions []int64
	getResponse    *clientv3.GetResponse
	getResponses   []*clientv3.GetResponse
	getCalls       int
}

func (f *fakeResolverClient) Watch(
	ctx context.Context,
	key string,
	opts ...clientv3.OpOption,
) clientv3.WatchChan {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.watchCalls++
	f.watchContexts = append(f.watchContexts, ctx)
	f.watchRevisions = append(
		f.watchRevisions,
		clientv3.OpGet(key, opts...).Rev(),
	)
	if len(f.watchChannels) == 0 {
		return make(chan clientv3.WatchResponse)
	}
	channel := f.watchChannels[0]
	f.watchChannels = f.watchChannels[1:]
	return channel
}

func (f *fakeResolverClient) Get(
	context.Context,
	string,
	...clientv3.OpOption,
) (*clientv3.GetResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.getCalls++
	if len(f.getResponses) > 0 {
		response := f.getResponses[0]
		f.getResponses = f.getResponses[1:]
		return response, nil
	}
	if f.getResponse != nil {
		return f.getResponse, nil
	}
	return &clientv3.GetResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 1},
	}, nil
}

func (f *fakeResolverClient) watchCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.watchCalls
}

func (f *fakeResolverClient) watchRevision(index int) int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	if index >= len(f.watchRevisions) {
		return 0
	}
	return f.watchRevisions[index]
}

func (f *fakeResolverClient) getCallCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.getCalls
}

func (f *fakeResolverClient) firstWatchContext() context.Context {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.watchContexts) == 0 {
		return nil
	}
	return f.watchContexts[0]
}

func TestResolverWatchStartsAfterSnapshotRevision(t *testing.T) {
	watchResponses := make(chan clientv3.WatchResponse)
	client := &fakeResolverClient{
		getResponse: &clientv3.GetResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: 41},
		},
		watchChannels: []clientv3.WatchChan{watchResponses},
	}
	ctx, cancel := context.WithCancel(context.Background())
	ticker := time.NewTicker(time.Hour)
	r := &resolver{
		kv:     client,
		cc:     &recordingResolverClientConn{},
		stopCh: make(chan struct{}),
		rn:     make(chan struct{}, 1),
		t:      ticker,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watch(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for client.watchCallCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if revision := client.watchRevision(0); revision != 42 {
		cancel()
		ticker.Stop()
		<-done
		t.Fatalf("watch revision = %d, want 42", revision)
	}

	cancel()
	ticker.Stop()
	<-done
}

func TestResolverWatchRestartsAfterChannelClose(t *testing.T) {
	first := make(chan clientv3.WatchResponse)
	close(first)
	second := make(chan clientv3.WatchResponse)
	client := &fakeResolverClient{
		watchChannels: []clientv3.WatchChan{first, second},
	}
	ctx, cancel := context.WithCancel(context.Background())
	ticker := time.NewTicker(time.Hour)
	r := &resolver{
		kv:     client,
		cc:     &recordingResolverClientConn{},
		stopCh: make(chan struct{}),
		rn:     make(chan struct{}, 1),
		t:      ticker,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watch(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for client.watchCallCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if calls := client.watchCallCount(); calls != 2 {
		cancel()
		ticker.Stop()
		<-done
		t.Fatalf("Watch calls = %d, want 2", calls)
	}

	cancel()
	ticker.Stop()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("resolver watch did not stop after context cancellation")
	}
}

func TestResolverWatchResyncsAfterCompaction(t *testing.T) {
	compacted := make(chan clientv3.WatchResponse, 1)
	compacted <- clientv3.WatchResponse{
		Canceled:        true,
		CompactRevision: 10,
	}
	next := make(chan clientv3.WatchResponse)
	client := &fakeResolverClient{
		getResponses: []*clientv3.GetResponse{
			{Header: &etcdserverpb.ResponseHeader{Revision: 5}},
			{Header: &etcdserverpb.ResponseHeader{Revision: 20}},
		},
		watchChannels: []clientv3.WatchChan{compacted, next},
	}
	ctx, cancel := context.WithCancel(context.Background())
	ticker := time.NewTicker(time.Hour)
	r := &resolver{
		kv:     client,
		cc:     &recordingResolverClientConn{},
		stopCh: make(chan struct{}),
		rn:     make(chan struct{}, 1),
		t:      ticker,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watch(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for client.watchCallCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if calls := client.watchCallCount(); calls != 2 {
		cancel()
		ticker.Stop()
		<-done
		t.Fatalf("Watch calls = %d, want 2", calls)
	}
	if revision := client.watchRevision(0); revision != 6 {
		t.Fatalf("initial watch revision = %d, want 6", revision)
	}
	if revision := client.watchRevision(1); revision != 21 {
		t.Fatalf("watch revision after compaction = %d, want 21", revision)
	}

	cancel()
	ticker.Stop()
	<-done
}

func TestResolverWatchIgnoresEventsOlderThanLatestSnapshot(t *testing.T) {
	current := metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "127.0.0.1:9000",
		InstanceID:  "instance-1",
		Weight:      100,
		Status:      metadata.ServiceStatusUp,
	}
	currentValue, err := json.Marshal(current)
	if err != nil {
		t.Fatal(err)
	}
	watchResponses := make(chan clientv3.WatchResponse, 1)
	client := &fakeResolverClient{
		getResponses: []*clientv3.GetResponse{
			{
				Header: &etcdserverpb.ResponseHeader{Revision: 1},
				Kvs: []*mvccpb.KeyValue{{
					Value: currentValue,
				}},
			},
			{
				Header: &etcdserverpb.ResponseHeader{Revision: 10},
				Kvs: []*mvccpb.KeyValue{{
					Value: currentValue,
				}},
			},
		},
		watchChannels: []clientv3.WatchChan{watchResponses},
	}
	cc := &recordingResolverClientConn{}
	ctx, cancel := context.WithCancel(context.Background())
	ticker := time.NewTicker(time.Hour)
	r := &resolver{
		kv:     client,
		cc:     cc,
		stopCh: make(chan struct{}),
		rn:     make(chan struct{}, 1),
		t:      ticker,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watch(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for client.watchCallCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	r.ResolveNow(grpcResolver.ResolveNowOptions{})
	for client.getCallCount() < 2 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}

	stale := current
	stale.Weight = 1
	event := putEvent(t, stale)
	event.Kv.ModRevision = 9
	watchResponses <- clientv3.WatchResponse{
		Header: etcdserverpb.ResponseHeader{Revision: 9},
		Events: []*clientv3.Event{event},
	}
	for len(watchResponses) > 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	time.Sleep(10 * time.Millisecond)

	cancel()
	ticker.Stop()
	<-done

	value, ok := r.store.Load(current.Address)
	if !ok {
		t.Fatal("current service missing from resolver store")
	}
	if got := value.(metadata.ServiceMetadata).Weight; got != 100 {
		t.Fatalf("resolved weight = %d, want latest snapshot weight 100", got)
	}
}

func TestResolverWatchCancellationRetryPolicy(t *testing.T) {
	tests := []struct {
		name string
		err  error
		want bool
	}{
		{name: "compacted", err: rpctypes.ErrCompacted, want: true},
		{name: "future revision", err: rpctypes.ErrFutureRev, want: true},
		{
			name: "temporarily unavailable",
			err:  status.Error(codes.Unavailable, "unavailable"),
			want: true,
		},
		{
			name: "permission denied",
			err:  status.Error(codes.PermissionDenied, "denied"),
			want: false,
		},
		{
			name: "invalid argument",
			err:  status.Error(codes.InvalidArgument, "invalid"),
			want: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			if got := isRetriableResolverWatchError(test.err); got != test.want {
				t.Fatalf("retry decision = %t, want %t", got, test.want)
			}
		})
	}
}

func TestResolverCloseCancelsWatchAndIsIdempotent(t *testing.T) {
	client := &fakeResolverClient{
		watchChannels: []clientv3.WatchChan{
			make(chan clientv3.WatchResponse),
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &resolver{
		kv:        client,
		cc:        &recordingResolverClientConn{},
		stopCh:    make(chan struct{}),
		rn:        make(chan struct{}, 1),
		t:         time.NewTicker(time.Hour),
		cancel:    cancel,
		watchDone: make(chan struct{}),
	}
	go func() {
		defer close(r.watchDone)
		r.watch(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for client.firstWatchContext() == nil && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	watchCtx := client.firstWatchContext()
	if watchCtx == nil {
		t.Fatal("resolver watch did not start")
	}

	r.Close()
	r.Close()

	select {
	case <-watchCtx.Done():
	default:
		t.Fatal("resolver Close did not cancel etcd watch context")
	}
	select {
	case <-r.watchDone:
	default:
		t.Fatal("resolver Close returned before watch goroutine exited")
	}
}

func TestResolverResolveNowRemovesMissingInstances(t *testing.T) {
	current := metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "127.0.0.1:9001",
		InstanceID:  "current",
		Weight:      100,
		Status:      metadata.ServiceStatusUp,
	}
	currentValue, err := json.Marshal(current)
	if err != nil {
		t.Fatal(err)
	}
	client := &fakeResolverClient{
		getResponse: &clientv3.GetResponse{
			Header: &etcdserverpb.ResponseHeader{Revision: 2},
			Kvs: []*mvccpb.KeyValue{{
				Key:   []byte("/grpc/users/current"),
				Value: currentValue,
			}},
		},
	}
	cc := &recordingResolverClientConn{}
	r := &resolver{
		kv: client,
		cc: cc,
	}
	r.store.Store("127.0.0.1:9000", metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "127.0.0.1:9000",
		InstanceID:  "stale",
		Weight:      100,
		Status:      metadata.ServiceStatusUp,
	})

	if _, err := r.resolveNow(context.Background()); err != nil {
		t.Fatal(err)
	}

	if _, ok := r.store.Load("127.0.0.1:9000"); ok {
		t.Fatal("stale instance remained after full resolution")
	}
	if _, ok := r.store.Load(current.Address); !ok {
		t.Fatal("current instance missing after full resolution")
	}
	if len(cc.state.Endpoints) != 1 ||
		cc.state.Endpoints[0].Addresses[0].Addr != current.Address {
		t.Fatalf("resolved endpoints = %+v, want only %s", cc.state.Endpoints, current.Address)
	}
}

func TestResolverWatchPublishesEventBatchOnce(t *testing.T) {
	watchResponses := make(chan clientv3.WatchResponse, 1)
	client := &fakeResolverClient{
		watchChannels: []clientv3.WatchChan{watchResponses},
	}
	cc := &recordingResolverClientConn{}
	ctx, cancel := context.WithCancel(context.Background())
	ticker := time.NewTicker(time.Hour)
	r := &resolver{
		kv:     client,
		cc:     cc,
		stopCh: make(chan struct{}),
		rn:     make(chan struct{}, 1),
		t:      ticker,
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		r.watch(ctx)
	}()

	deadline := time.Now().Add(time.Second)
	for client.watchCallCount() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	before := cc.updateCount()
	watchResponses <- clientv3.WatchResponse{
		Header: etcdserverpb.ResponseHeader{Revision: 2},
		Events: []*clientv3.Event{
			putEventAtRevision(t, metadata.ServiceMetadata{
				ServiceName: "users",
				Address:     "127.0.0.1:9000",
				InstanceID:  "first",
				Weight:      100,
				Status:      metadata.ServiceStatusUp,
			}, 2),
			putEventAtRevision(t, metadata.ServiceMetadata{
				ServiceName: "users",
				Address:     "127.0.0.1:9001",
				InstanceID:  "second",
				Weight:      100,
				Status:      metadata.ServiceStatusUp,
			}, 2),
		},
	}
	for cc.updateCount() == before && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	cancel()
	ticker.Stop()
	<-done

	if updates := cc.updateCount() - before; updates != 1 {
		t.Fatalf("resolver state update delta = %d, want 1", updates)
	}
}

type recordingResolverClientConn struct {
	grpcResolver.ClientConn
	mu      sync.Mutex
	state   grpcResolver.State
	updates int
}

func (c *recordingResolverClientConn) UpdateState(state grpcResolver.State) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state = state
	c.updates++
	return nil
}

func (c *recordingResolverClientConn) ReportError(error) {}

func (c *recordingResolverClientConn) updateCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.updates
}

func TestHandleWatchEventFiltersStatusAndRestoresUpService(t *testing.T) {
	cc := &recordingResolverClientConn{}
	r := &resolver{cc: cc}
	meta := metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "127.0.0.1:9000",
		InstanceID:  "instance-1",
		Weight:      30,
		Status:      metadata.ServiceStatusDown,
	}

	r.handleWatchEvent(putEvent(t, meta))
	if _, ok := r.store.Load(meta.Address); ok {
		t.Fatal("down service remained in resolver store")
	}

	meta.Status = metadata.ServiceStatusUp
	r.handleWatchEvent(putEvent(t, meta))
	if _, ok := r.store.Load(meta.Address); !ok {
		t.Fatal("up service was not restored to resolver store")
	}
	if len(cc.state.Addresses) != 0 {
		t.Fatalf("legacy resolved addresses = %d, want 0", len(cc.state.Addresses))
	}
	if len(cc.state.Endpoints) != 1 {
		t.Fatalf("resolved endpoints = %d, want 1", len(cc.state.Endpoints))
	}
	if got := GetWeightFromEndpoint(cc.state.Endpoints[0]); got != 30 {
		t.Fatalf("resolved weight = %d, want 30", got)
	}
	if got := cc.state.Endpoints[0].Addresses[0].Addr; got != meta.Address {
		t.Fatalf("resolved address = %q, want %q", got, meta.Address)
	}
}

func putEvent(t *testing.T, meta metadata.ServiceMetadata) *clientv3.Event {
	return putEventAtRevision(t, meta, 0)
}

func putEventAtRevision(
	t *testing.T,
	meta metadata.ServiceMetadata,
	revision int64,
) *clientv3.Event {
	t.Helper()
	value, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return &clientv3.Event{
		Type: mvccpb.PUT,
		Kv: &mvccpb.KeyValue{
			Value:       value,
			ModRevision: revision,
		},
	}
}

func TestResolverRollingRestartSameAddressDoesNotEvictNewInstance(t *testing.T) {
	cc := &recordingResolverClientConn{}
	r := &resolver{cc: cc}

	oldMeta := metadata.ServiceMetadata{
		ServiceName:  "users",
		Address:      "10.0.0.1:9000",
		InstanceID:   "old-id",
		Weight:       50,
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 100,
	}
	newMeta := metadata.ServiceMetadata{
		ServiceName:  "users",
		Address:      "10.0.0.1:9000",
		InstanceID:   "new-id",
		Weight:       100,
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 200,
	}
	oldPut := putEvent(t, oldMeta)
	oldPut.Kv.Key = []byte("/grpc/users/old-id")
	newPut := putEvent(t, newMeta)
	newPut.Kv.Key = []byte("/grpc/users/new-id")

	r.handleWatchEvent(oldPut)
	r.handleWatchEvent(newPut)
	// 旧实例下线或租约过期删除，同地址的新实例必须保留。
	r.handleWatchEvent(&clientv3.Event{
		Type: mvccpb.DELETE,
		Kv:   &mvccpb.KeyValue{Key: []byte("/grpc/users/old-id")},
	})

	if len(cc.state.Endpoints) != 1 {
		t.Fatalf("endpoints len = %d, want 1", len(cc.state.Endpoints))
	}
	if got := GetWeightFromEndpoint(cc.state.Endpoints[0]); got != 100 {
		t.Fatalf("weight = %d, want 100 (new instance)", got)
	}
}

func TestResolverEmptyEndpointsIsNonNilAndDeterministicOrder(t *testing.T) {
	cc := &recordingResolverClientConn{}
	r := &resolver{cc: cc}

	evB := putEvent(t, metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "10.0.0.2:9000",
		InstanceID:  "b",
		Weight:      10,
		Status:      metadata.ServiceStatusUp,
	})
	evB.Kv.Key = []byte("/grpc/users/b")
	evA := putEvent(t, metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "10.0.0.1:9000",
		InstanceID:  "a",
		Weight:      20,
		Status:      metadata.ServiceStatusUp,
	})
	evA.Kv.Key = []byte("/grpc/users/a")

	r.handleWatchEvent(evB)
	r.handleWatchEvent(evA)
	if len(cc.state.Endpoints) != 2 ||
		cc.state.Endpoints[0].Addresses[0].Addr != "10.0.0.1:9000" ||
		cc.state.Endpoints[1].Addresses[0].Addr != "10.0.0.2:9000" {
		t.Fatalf("endpoints order = %+v, want sorted addresses", cc.state.Endpoints)
	}

	r.handleWatchEvent(&clientv3.Event{Type: mvccpb.DELETE, Kv: &mvccpb.KeyValue{Key: []byte("/grpc/users/a")}})
	r.handleWatchEvent(&clientv3.Event{Type: mvccpb.DELETE, Kv: &mvccpb.KeyValue{Key: []byte("/grpc/users/b")}})
	if cc.state.Endpoints == nil || len(cc.state.Endpoints) != 0 {
		t.Fatalf("empty endpoints = %#v, want explicit non-nil empty slice", cc.state.Endpoints)
	}
}

func TestEtcdBuilderAndRegistryRejectEmptyEndpoints(t *testing.T) {
	b := NewEtcdBuilder(&config.EtcdConfig{})
	if b.initErr == nil {
		t.Fatal("NewEtcdBuilder accepted empty endpoints without initErr")
	}
	if _, err := b.Build(grpcResolver.Target{}, &recordingResolverClientConn{}, grpcResolver.BuildOptions{}); err == nil {
		t.Fatal("Build succeeded with empty endpoints")
	}

	if _, err := NewEtcdRegistry(&config.ServerConfig{}); err == nil {
		t.Fatal("NewEtcdRegistry accepted empty endpoints")
	}
}

func TestResolverPropagatesFullMetadataToEndpoint(t *testing.T) {
	cc := &recordingResolverClientConn{}
	r := &resolver{cc: cc}

	expected := metadata.ServiceMetadata{
		ServiceName:  "order.OrderService",
		Version:      "v2.3.0",
		Address:      "10.0.1.8:9000",
		Env:          "staging",
		Weight:       65,
		Tags:         []string{"canary", "blue"},
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 1700001234,
		InstanceID:   "inst-order-1",
		Properties: map[string]string{
			"lane": "gray",
			"zone": "az-2",
		},
	}
	ev := putEvent(t, expected)
	ev.Kv.Key = []byte("/grpc/order.OrderService/inst-order-1")
	r.handleWatchEvent(ev)

	if len(cc.state.Endpoints) != 1 {
		t.Fatalf("endpoints len = %d, want 1", len(cc.state.Endpoints))
	}
	ep := cc.state.Endpoints[0]
	if got := GetWeightFromEndpoint(ep); got != 65 {
		t.Fatalf("weight = %d, want 65", got)
	}
	gotMeta, ok := GetMetadataFromEndpoint(ep)
	if !ok {
		t.Fatal("GetMetadataFromEndpoint ok = false, want true")
	}
	if gotMeta.Version != expected.Version ||
		gotMeta.Env != expected.Env ||
		gotMeta.Weight != expected.Weight ||
		gotMeta.RegisterTime != expected.RegisterTime ||
		gotMeta.InstanceID != expected.InstanceID ||
		len(gotMeta.Tags) != 2 || gotMeta.Tags[0] != "canary" ||
		gotMeta.Properties["lane"] != "gray" || gotMeta.Properties["zone"] != "az-2" {
		t.Fatalf("endpoint metadata = %+v, want %+v", gotMeta, expected)
	}
	if !ep.Attributes.Equal(ep.Attributes) {
		t.Fatal("endpoint attributes self-equality failed")
	}

	// 同时验证全量快照路径（resolveNow）同样透传完整元数据。
	snapshotCC := &recordingResolverClientConn{}
	snapshotVal, err := json.Marshal(expected)
	if err != nil {
		t.Fatal(err)
	}
	snapshotResolver := &resolver{
		kv: &fakeResolverClient{
			getResponse: &clientv3.GetResponse{
				Header: &etcdserverpb.ResponseHeader{Revision: 10},
				Kvs: []*mvccpb.KeyValue{{
					Key:   []byte("/grpc/order.OrderService/inst-order-1"),
					Value: snapshotVal,
				}},
			},
		},
		cc: snapshotCC,
	}
	if _, err := snapshotResolver.resolveNow(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(snapshotCC.state.Endpoints) != 1 {
		t.Fatalf("snapshot endpoints len = %d, want 1", len(snapshotCC.state.Endpoints))
	}
	snapMeta, ok := GetMetadataFromEndpoint(snapshotCC.state.Endpoints[0])
	if !ok || snapMeta.Properties["lane"] != "gray" || snapMeta.Version != expected.Version {
		t.Fatalf("snapshot endpoint metadata = %+v, ok=%v; want %+v", snapMeta, ok, expected)
	}
}
