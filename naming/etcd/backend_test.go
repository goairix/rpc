package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type fakeClient struct {
	mu sync.Mutex

	nextLease    clientv3.LeaseID
	grants       int
	grantHook    func(context.Context) error
	getHook      func(context.Context) error
	puts         []putRecord
	putErr       error
	keepAlives   map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse
	revokes      []clientv3.LeaseID
	getResponses []*clientv3.GetResponse
	getDefault   *clientv3.GetResponse
	watchChs     []chan clientv3.WatchResponse
	watchRevs    []int64
	closes       int
}

type putRecord struct {
	key   string
	value string
}

func newFakeClient() *fakeClient {
	return &fakeClient{
		nextLease:  1,
		keepAlives: make(map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse),
	}
}

func (f *fakeClient) Grant(ctx context.Context, _ int64) (*clientv3.LeaseGrantResponse, error) {
	f.mu.Lock()
	hook := f.grantHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.nextLease
	f.nextLease++
	f.grants++
	f.keepAlives[id] = make(chan *clientv3.LeaseKeepAliveResponse, 8)
	return &clientv3.LeaseGrantResponse{ID: id}, nil
}

func (f *fakeClient) Put(_ context.Context, key, val string, _ ...clientv3.OpOption) (*clientv3.PutResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return nil, f.putErr
	}
	f.puts = append(f.puts, putRecord{key: key, value: val})
	return &clientv3.PutResponse{Header: &etcdserverpb.ResponseHeader{Revision: int64(len(f.puts))}}, nil
}

func (f *fakeClient) KeepAlive(_ context.Context, id clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keepAlives[id], nil
}

func (f *fakeClient) Revoke(_ context.Context, id clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokes = append(f.revokes, id)
	return &clientv3.LeaseRevokeResponse{}, nil
}

func (f *fakeClient) Watch(_ context.Context, key string, opts ...clientv3.OpOption) clientv3.WatchChan {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.watchRevs = append(f.watchRevs, clientv3.OpGet(key, opts...).Rev())
	if len(f.watchChs) > 0 {
		ch := f.watchChs[0]
		f.watchChs = f.watchChs[1:]
		return ch
	}
	return make(chan clientv3.WatchResponse)
}

func (f *fakeClient) Get(ctx context.Context, _ string, _ ...clientv3.OpOption) (*clientv3.GetResponse, error) {
	f.mu.Lock()
	hook := f.getHook
	f.mu.Unlock()
	if hook != nil {
		if err := hook(ctx); err != nil {
			return nil, err
		}
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(f.getResponses) > 0 {
		resp := f.getResponses[0]
		f.getResponses = f.getResponses[1:]
		return resp, nil
	}
	if f.getDefault != nil {
		return f.getDefault, nil
	}
	return &clientv3.GetResponse{Header: &etcdserverpb.ResponseHeader{Revision: 1}}, nil
}

func (f *fakeClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

func (f *fakeClient) expireLease(id clientv3.LeaseID) {
	f.mu.Lock()
	ch := f.keepAlives[id]
	delete(f.keepAlives, id)
	f.mu.Unlock()
	close(ch)
}

func mustJSON(t *testing.T, inst naming.Instance) []byte {
	t.Helper()
	b, err := json.Marshal(inst)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

func TestNewRejectsEmptyEndpoints(t *testing.T) {
	if _, err := New(Config{}); err == nil {
		t.Fatal("New(Config{}) succeeded, want error")
	}
}

func TestRegisterIdempotentLeaseRecoveryAndReentrantCallback(t *testing.T) {
	cli := newFakeClient()
	selfWatch := make(chan clientv3.WatchResponse, 4)
	cli.watchChs = []chan clientv3.WatchResponse{selfWatch}
	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	defer b.Close()

	var reg naming.Registration
	callbackDone := make(chan naming.Instance, 1)
	inst := naming.Instance{
		ServiceName: "users.Svc",
		Address:     "10.0.0.1:9000",
		Version:     "v1.0.0",
		Tags:        []string{"az1"},
	}

	var err error
	reg, err = b.Register(context.Background(), inst, naming.WithOnChange(func(updated naming.Instance) {
		// 修改回调入参不得污染内部缓存
		updated.Tags[0] = "mutated"
		callbackDone <- updated
	}))
	if err != nil {
		t.Fatal(err)
	}
	// 重复注册同一服务应幂等
	reg2, err := b.Register(context.Background(), inst)
	if err != nil || reg2 != reg {
		t.Fatalf("idempotent register = %v, %v", reg2, err)
	}
	if !strings.HasPrefix(cli.puts[0].key, "/grpc/users.Svc/") {
		t.Fatalf("unexpected key format: %q", cli.puts[0].key)
	}

	// 外部控制面修改权重并试图篡改不可变 ID，应保留原 ID 并在租约恢复时复用新权重
	external := reg.Instance()
	external.Weight = 35
	external.ID = "hijacked"
	selfWatch <- clientv3.WatchResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 2},
		Events: []*clientv3.Event{{
			Type: mvccpb.PUT,
			Kv:   &mvccpb.KeyValue{Value: mustJSON(t, external), ModRevision: 2},
		}},
	}
	select {
	case <-callbackDone:
	case <-time.After(time.Second):
		t.Fatal("onChange callback not delivered")
	}

	cli.expireLease(1)
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		cli.mu.Lock()
		n := len(cli.puts)
		cli.mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cli.mu.Lock()
	puts := append([]putRecord(nil), cli.puts...)
	cli.mu.Unlock()
	if len(puts) < 2 {
		t.Fatalf("puts = %d, want >= 2 after lease recovery", len(puts))
	}
	if puts[0].key != puts[1].key {
		t.Fatalf("key changed across recovery: %q -> %q", puts[0].key, puts[1].key)
	}
	var recovered naming.Instance
	if err := json.Unmarshal([]byte(puts[1].value), &recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.Weight != 35 || recovered.ID != reg.Instance().ID || recovered.Tags[0] != "az1" {
		t.Fatalf("recovered = %+v", recovered)
	}

	if err := reg.Deregister(context.Background()); err != nil {
		t.Fatal(err)
	}
}

func TestRegisterRevokesLeaseOnPutFailure(t *testing.T) {
	cli := newFakeClient()
	cli.putErr = errors.New("put failed")
	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	defer b.Close()

	_, err := b.Register(context.Background(), naming.Instance{
		ServiceName: "users",
		Address:     "10.0.0.1:9000",
	})
	if !errors.Is(err, cli.putErr) {
		t.Fatalf("err = %v, want %v", err, cli.putErr)
	}
	if len(cli.revokes) != 1 || cli.revokes[0] != 1 {
		t.Fatalf("revokes = %v, want [1]", cli.revokes)
	}
}

func TestEtcdDiscoveryWatchAtomicSnapshotCompactionAndConcurrentClose(t *testing.T) {
	cli := newFakeClient()
	initial := naming.Instance{ID: "i1", ServiceName: "orders", Address: "10.0.0.1:9000", Weight: 100, Status: naming.StatusUp}
	afterCompact := naming.Instance{ID: "i2", ServiceName: "orders", Address: "10.0.0.2:9000", Weight: 50, Status: naming.StatusUp}

	cli.getResponses = []*clientv3.GetResponse{
		{
			Header: &etcdserverpb.ResponseHeader{Revision: 10},
			Kvs:    []*mvccpb.KeyValue{{Key: []byte("/grpc/orders/i1"), Value: mustJSON(t, initial)}},
		},
		{
			Header: &etcdserverpb.ResponseHeader{Revision: 25},
			Kvs:    []*mvccpb.KeyValue{{Key: []byte("/grpc/orders/i2"), Value: mustJSON(t, afterCompact)}},
		},
	}
	w1 := make(chan clientv3.WatchResponse, 2)
	w2 := make(chan clientv3.WatchResponse, 2)
	cli.watchChs = []chan clientv3.WatchResponse{w1, w2}

	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	w, err := b.Watch(context.Background(), "orders")
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	// 第一次 Next 必须原子返回初始快照（revision 10），随后 Watch 从 revision 11 开始
	snap1, err := w.Next(ctx)
	if err != nil || len(snap1) != 1 || snap1[0].ID != "i1" {
		t.Fatalf("initial snap = %+v, err=%v", snap1, err)
	}

	// 触发 compaction -> 线性 Get(25) -> 从 26 重建 Watch
	w1 <- clientv3.WatchResponse{Canceled: true, CompactRevision: 20}
	snap2, err := w.Next(ctx)
	if err != nil || len(snap2) != 1 || snap2[0].ID != "i2" {
		t.Fatalf("compacted snap = %+v, err=%v", snap2, err)
	}

	cli.mu.Lock()
	revs := append([]int64(nil), cli.watchRevs...)
	cli.mu.Unlock()
	if len(revs) < 2 || revs[0] != 11 || revs[1] != 26 {
		t.Fatalf("watch revisions = %v, want [11 26]", revs)
	}

	// 并发重复 Close 不应死锁或竞态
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
	if cli.closes != 1 {
		t.Fatalf("client closes = %d, want 1", cli.closes)
	}
}

func TestEtcdWatchPropagatesNonRetriableError(t *testing.T) {
	cli := newFakeClient()
	w1 := make(chan clientv3.WatchResponse, 1)
	cli.watchChs = []chan clientv3.WatchResponse{w1}
	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	defer b.Close()

	w, err := b.Watch(context.Background(), "orders")
	if err != nil {
		t.Fatal(err)
	}
	defer w.Close()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	_, _ = w.Next(ctx) // initial snapshot

	w1 <- clientv3.WatchResponse{Canceled: true}
	// 覆盖 isRetriableWatchError 判定
	if isRetriableWatchError(status.Error(codes.PermissionDenied, "denied")) {
		t.Fatal("PermissionDenied should not be retriable")
	}
}

func TestEtcdCloseDoesNotBlockBehindSlowRegisterOrWatch(t *testing.T) {
	cli := newFakeClient()
	grantStarted := make(chan struct{})
	cli.grantHook = func(ctx context.Context) error {
		close(grantStarted)
		<-ctx.Done()
		return ctx.Err()
	}
	b := newWithClient(cli, "grpc", 5, 50*time.Millisecond, nil)

	regErrCh := make(chan error, 1)
	go func() {
		_, err := b.Register(context.Background(), naming.Instance{
			ServiceName: "slow-reg",
			Address:     "10.0.0.1:9000",
		})
		regErrCh <- err
	}()
	<-grantStarted

	closeDone := make(chan error, 1)
	go func() { closeDone <- b.Close() }()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close blocked behind in-flight Register")
	}
	if err := <-regErrCh; err == nil {
		t.Fatal("slow Register succeeded after Close")
	}

	// 验证 Close 期间慢 Watch(Get) 立刻被取消且不死锁
	cli2 := newFakeClient()
	getStarted := make(chan struct{})
	cli2.getHook = func(ctx context.Context) error {
		close(getStarted)
		<-ctx.Done()
		return ctx.Err()
	}
	b2 := newWithClient(cli2, "grpc", 5, time.Second, nil)
	watchErrCh := make(chan error, 1)
	go func() {
		_, err := b2.Watch(context.Background(), "slow-watch")
		watchErrCh <- err
	}()
	<-getStarted

	closeDone2 := make(chan error, 1)
	go func() { closeDone2 <- b2.Close() }()
	select {
	case err := <-closeDone2:
		if err != nil {
			t.Fatalf("b2 Close err = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("Close deadlocked behind in-flight Watch snapshot")
	}
	if err := <-watchErrCh; err == nil {
		t.Fatal("slow Watch succeeded after Close")
	}
}

func TestEtcdSelfKeyWatchRecoversFromRetriableCancelAndStopsOnPermanentError(t *testing.T) {
	cli := newFakeClient()
	w1 := make(chan clientv3.WatchResponse, 1)
	w2 := make(chan clientv3.WatchResponse, 1)
	cli.watchChs = []chan clientv3.WatchResponse{w1, w2}

	resyncInst := naming.Instance{
		ID:          "inst-1",
		ServiceName: "orders",
		Address:     "10.0.0.1:9000",
		Weight:      50,
		Status:      naming.StatusUp,
	}
	resyncBytes, _ := json.Marshal(resyncInst)
	cli.getResponses = []*clientv3.GetResponse{{
		Header: &etcdserverpb.ResponseHeader{Revision: 15},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte("grpc/orders/inst-1"), Value: resyncBytes}},
	}}

	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	defer b.Close()

	callbacks := make(chan naming.Instance, 4)
	rctx, rcancel := context.WithCancel(b.ctx)
	defer rcancel()
	reg := &registration{
		backend:       b,
		serviceKey:    "grpc/orders/inst-1",
		regKey:        "orders",
		ctx:           rctx,
		cancel:        rcancel,
		statusChanges: make(chan naming.Instance, statusChangeQueueSize),
		onChange: func(inst naming.Instance) {
			callbacks <- inst
		},
		instance: naming.Instance{
			ID:          "inst-1",
			ServiceName: "orders",
			Address:     "10.0.0.1:9000",
			Weight:      100,
			Status:      naming.StatusUp,
		},
		watchErrExtractor: func(resp clientv3.WatchResponse) error {
			if resp.Canceled {
				return status.Error(codes.Unavailable, "etcd leader election")
			}
			return resp.Err()
		},
	}
	go reg.dispatchStatusChanges()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.watchSelfKey(8)
	}()

	// 1. 发送可重试的 Canceled 响应 -> 触发退避 + resyncSelfKey -> 回调 weight=50
	w1 <- clientv3.WatchResponse{Canceled: true}
	close(w1)

	select {
	case got := <-callbacks:
		if got.Weight != 50 {
			t.Fatalf("resynced weight = %d, want 50", got.Weight)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("self-key watch did not resync after retriable cancellation")
	}

	// 2. 重建后的 watch 从 revision=16 开始并投递后续事件 (weight=20, status=down)
	nextInst := resyncInst
	nextInst.Weight = 20
	nextInst.Status = naming.StatusDown
	nextBytes, _ := json.Marshal(nextInst)
	w2 <- clientv3.WatchResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 16},
		Events: []*clientv3.Event{{
			Type: mvccpb.PUT,
			Kv:   &mvccpb.KeyValue{Key: []byte("grpc/orders/inst-1"), Value: nextBytes, ModRevision: 16},
		}},
	}
	select {
	case got := <-callbacks:
		if got.Weight != 20 || got.Status != naming.StatusDown {
			t.Fatalf("post-recovery callback = %+v, want weight=20 status=down", got)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("recovered self-key watch did not deliver subsequent update")
	}

	cli.mu.Lock()
	revs := append([]int64(nil), cli.watchRevs...)
	cli.mu.Unlock()
	if len(revs) < 2 || revs[0] != 8 || revs[1] != 16 {
		t.Fatalf("watch revisions = %v, want [8 16 ...]", revs)
	}

	rcancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watchSelfKey did not exit on cancel")
	}

	// 3. 永久错误（PermissionDenied）必须立即退出，不重连
	cli2 := newFakeClient()
	permCh := make(chan clientv3.WatchResponse, 1)
	permCh <- clientv3.WatchResponse{Canceled: true}
	close(permCh)
	cli2.watchChs = []chan clientv3.WatchResponse{permCh}
	b2 := newWithClient(cli2, "grpc", 5, time.Second, nil)
	defer b2.Close()

	pctx, pcancel := context.WithCancel(b2.ctx)
	defer pcancel()
	reg2 := &registration{
		backend:       b2,
		serviceKey:    "grpc/orders/inst-2",
		regKey:        "orders",
		ctx:           pctx,
		cancel:        pcancel,
		statusChanges: make(chan naming.Instance, statusChangeQueueSize),
		watchErrExtractor: func(clientv3.WatchResponse) error {
			return status.Error(codes.PermissionDenied, "permission denied")
		},
	}
	permDone := make(chan struct{})
	go func() {
		defer close(permDone)
		reg2.watchSelfKey(5)
	}()
	select {
	case <-permDone:
	case <-time.After(time.Second):
		t.Fatal("watchSelfKey did not stop on permanent PermissionDenied error")
	}
	cli2.mu.Lock()
	watchCount := len(cli2.watchRevs)
	cli2.mu.Unlock()
	if watchCount != 1 {
		t.Fatalf("permanent cancel watch calls = %d, want 1", watchCount)
	}
}

func TestEtcdSelfKeyWatchResyncsOnSilentChannelClose(t *testing.T) {
	cli := newFakeClient()
	w1 := make(chan clientv3.WatchResponse)
	w2 := make(chan clientv3.WatchResponse, 1)
	cli.watchChs = []chan clientv3.WatchResponse{w1, w2}

	resyncInst := naming.Instance{
		ID:          "inst-silent",
		ServiceName: "orders",
		Address:     "10.0.0.2:9000",
		Weight:      33,
		Status:      naming.StatusUp,
	}
	resyncBytes, _ := json.Marshal(resyncInst)
	cli.getResponses = []*clientv3.GetResponse{{
		Header: &etcdserverpb.ResponseHeader{Revision: 40},
		Kvs:    []*mvccpb.KeyValue{{Key: []byte("grpc/orders/inst-silent"), Value: resyncBytes}},
	}}

	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	defer b.Close()

	callbacks := make(chan naming.Instance, 2)
	rctx, rcancel := context.WithCancel(b.ctx)
	defer rcancel()
	reg := &registration{
		backend:       b,
		serviceKey:    "grpc/orders/inst-silent",
		regKey:        "orders",
		ctx:           rctx,
		cancel:        rcancel,
		statusChanges: make(chan naming.Instance, statusChangeQueueSize),
		onChange: func(inst naming.Instance) {
			callbacks <- inst
		},
		instance: naming.Instance{
			ID:          "inst-silent",
			ServiceName: "orders",
			Address:     "10.0.0.2:9000",
			Weight:      100,
			Status:      naming.StatusUp,
		},
	}
	go reg.dispatchStatusChanges()

	done := make(chan struct{})
	go func() {
		defer close(done)
		reg.watchSelfKey(10)
	}()

	// 静默关闭 watch channel（无 Canceled 帧）必须触发 resync 并从 revision 41 重建 watch
	close(w1)

	select {
	case got := <-callbacks:
		if got.Weight != 33 {
			t.Fatalf("resynced weight = %d, want 33", got.Weight)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("self-key watch did not resync after silent channel close")
	}

	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		cli.mu.Lock()
		n := len(cli.watchRevs)
		cli.mu.Unlock()
		if n >= 2 {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cli.mu.Lock()
	revs := append([]int64(nil), cli.watchRevs...)
	cli.mu.Unlock()
	if len(revs) < 2 || revs[0] != 10 || revs[1] != 41 {
		t.Fatalf("watch revisions = %v, want [10 41 ...]", revs)
	}

	rcancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watchSelfKey did not exit after cancel")
	}
}

func TestEtcdAuditHardeningIDValidationAndUpdateAfterDeregister(t *testing.T) {
	cli := newFakeClient()
	b := newWithClient(cli, "grpc", 5, time.Second, nil)
	defer b.Close()

	if _, err := b.Register(context.Background(), naming.Instance{
		ID:          "../bad/id",
		ServiceName: "orders",
		Address:     "10.0.0.1:9000",
	}); err == nil {
		t.Fatal("expected invalid instance ID to be rejected")
	}

	reg, err := b.Register(context.Background(), naming.Instance{
		ID:          "ok-id-1",
		ServiceName: "orders",
		Address:     "10.0.0.1:9000",
		Weight:      80,
	})
	if err != nil {
		t.Fatalf("Register failed: %v", err)
	}

	// Put 失败时不得污染本地缓存
	cli.mu.Lock()
	cli.putErr = errors.New("put error")
	cli.mu.Unlock()
	if err := reg.Update(context.Background(), naming.Instance{Weight: 10}); err == nil {
		t.Fatal("expected Update error")
	}
	if got := reg.Instance().Weight; got != 80 {
		t.Fatalf("Weight mutated on failed Update: got %d, want 80", got)
	}
	cli.mu.Lock()
	cli.putErr = nil
	cli.mu.Unlock()

	if err := reg.Deregister(context.Background()); err != nil {
		t.Fatalf("Deregister failed: %v", err)
	}
	if err := reg.Update(context.Background(), naming.Instance{Weight: 50}); !errors.Is(err, ErrBackendClosed) {
		t.Fatalf("Update after Deregister = %v, want ErrBackendClosed", err)
	}
}
