package etcd

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/rpc/metadata"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestNotifyStatusChangeAllowsCallbackRegistration(t *testing.T) {
	registry := &etcd{}
	done := make(chan struct{})
	registry.OnStatusChange(func(metadata.ServiceMetadata) {
		registry.OnStatusChange(func(metadata.ServiceMetadata) {})
		close(done)
	})

	go registry.notifyStatusChange(metadata.ServiceMetadata{})
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("callback deadlocked while registering another callback")
	}
}

func TestWatchServiceKeyResyncsCurrentValueAfterCompaction(t *testing.T) {
	registry := &etcd{}
	instance := newWatchTestInstance()
	go registry.dispatchStatusChanges(instance)
	callback := make(chan metadata.ServiceMetadata, 1)
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		callback <- meta
	})

	first := make(chan clientv3.WatchResponse, 1)
	first <- clientv3.WatchResponse{Canceled: true, CompactRevision: 10}
	close(first)
	second := make(chan clientv3.WatchResponse)
	current := getResponse(t, 12, metadata.ServiceMetadata{
		ServiceName: "users",
		Status:      metadata.ServiceStatusUp,
		Weight:      40,
	})

	var calls atomic.Int32
	revisions := make(chan int64, 2)
	factory := func(
		ctx context.Context,
		key string,
		opts ...clientv3.OpOption,
	) clientv3.WatchChan {
		revisions <- clientv3.OpGet(key, opts...).Rev()
		if calls.Add(1) == 1 {
			return first
		}
		return second
	}
	get := func(
		context.Context,
		string,
		...clientv3.OpOption,
	) (*clientv3.GetResponse, error) {
		return current, nil
	}

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWith(instance.ctx, instance, 8, factory, get)
		close(done)
	}()

	select {
	case meta := <-callback:
		if meta.Weight != 40 {
			t.Fatalf("callback weight = %d, want 40", meta.Weight)
		}
	case <-time.After(time.Second):
		t.Fatal("watch did not resync the current value")
	}

	firstRevision, secondRevision := <-revisions, <-revisions
	if firstRevision != 8 || secondRevision != 13 {
		t.Fatalf(
			"watch revisions = %d, %d; want 8, 13",
			firstRevision,
			secondRevision,
		)
	}
	instance.cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watch did not stop after registry shutdown")
	}
}

func TestWatchServiceKeyRestartsAfterChannelClose(t *testing.T) {
	registry := &etcd{}
	instance := newWatchTestInstance()
	go registry.dispatchStatusChanges(instance)
	callback := make(chan metadata.ServiceMetadata, 1)
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		callback <- meta
	})

	first := make(chan clientv3.WatchResponse)
	close(first)
	second := make(chan clientv3.WatchResponse, 1)
	second <- watchResponse(t, 7, metadata.ServiceMetadata{
		ServiceName: "users",
		Status:      metadata.ServiceStatusUp,
		Weight:      60,
	})

	var calls atomic.Int32
	factory := func(
		context.Context,
		string,
		...clientv3.OpOption,
	) clientv3.WatchChan {
		if calls.Add(1) == 1 {
			return first
		}
		return second
	}

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWith(instance.ctx, instance, 5, factory, nil)
		close(done)
	}()

	select {
	case meta := <-callback:
		if meta.Weight != 60 {
			t.Fatalf("callback weight = %d, want 60", meta.Weight)
		}
	case <-time.After(time.Second):
		t.Fatal("watch did not recover after channel close")
	}
	instance.cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watch did not stop after registry shutdown")
	}
}

func TestWatchServiceKeyStopsAfterPermanentCancellation(t *testing.T) {
	registry := &etcd{}
	instance := newWatchTestInstance()
	var calls atomic.Int32
	factory := func(
		context.Context,
		string,
		...clientv3.OpOption,
	) clientv3.WatchChan {
		calls.Add(1)
		responses := make(chan clientv3.WatchResponse, 1)
		responses <- clientv3.WatchResponse{Canceled: true}
		close(responses)
		return responses
	}
	permanentErr := func(clientv3.WatchResponse) error {
		return status.Error(codes.PermissionDenied, "permission denied")
	}

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWithError(instance.ctx, instance, 5, factory, nil, permanentErr)
		close(done)
	}()

	select {
	case <-done:
		instance.cancel()
		if got := calls.Load(); got != 1 {
			t.Fatalf("watch attempts = %d, want 1", got)
		}
	case <-time.After(350 * time.Millisecond):
		instance.cancel()
		<-done
		t.Fatal("permanently canceled watch kept retrying")
	}
}

func TestWatchServiceKeyRetriesRetriableCancellationAndResyncs(t *testing.T) {
	registry := &etcd{}
	instance := newWatchTestInstance()
	go registry.dispatchStatusChanges(instance)
	callbacks := make(chan metadata.ServiceMetadata, 4)
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		callbacks <- meta
	})

	first := make(chan clientv3.WatchResponse, 1)
	first <- clientv3.WatchResponse{Canceled: true}
	close(first)

	second := make(chan clientv3.WatchResponse, 1)
	second <- watchResponse(t, 16, metadata.ServiceMetadata{
		ServiceName: "users",
		Status:      metadata.ServiceStatusDown,
		Weight:      20,
	})

	current := getResponse(t, 15, metadata.ServiceMetadata{
		ServiceName: "users",
		Status:      metadata.ServiceStatusUp,
		Weight:      50,
	})

	var watchCalls atomic.Int32
	var getCalls atomic.Int32
	revisions := make(chan int64, 2)
	factory := func(
		ctx context.Context,
		key string,
		opts ...clientv3.OpOption,
	) clientv3.WatchChan {
		revisions <- clientv3.OpGet(key, opts...).Rev()
		if watchCalls.Add(1) == 1 {
			return first
		}
		return second
	}
	get := func(
		context.Context,
		string,
		...clientv3.OpOption,
	) (*clientv3.GetResponse, error) {
		getCalls.Add(1)
		return current, nil
	}
	unavailableErr := func(r clientv3.WatchResponse) error {
		if r.Canceled {
			return status.Error(codes.Unavailable, "etcd temporarily unavailable")
		}
		return r.Err()
	}

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWithError(instance.ctx, instance, 8, factory, get, unavailableErr)
		close(done)
	}()

	// 1. 先通过 resyncServiceKey 收到重连前快照（weight=50）。
	select {
	case meta := <-callbacks:
		if meta.Weight != 50 {
			t.Fatalf("resynced callback weight = %d, want 50", meta.Weight)
		}
	case <-time.After(time.Second):
		t.Fatal("watch did not resync after retriable cancellation")
	}

	// 2. 重建后的 Watch 继续投递后续事件（status=down, weight=20）。
	select {
	case meta := <-callbacks:
		if meta.Status != metadata.ServiceStatusDown || meta.Weight != 20 {
			t.Fatalf("post-recovery callback = %+v, want status=down weight=20", meta)
		}
	case <-time.After(time.Second):
		t.Fatal("recovered watch did not deliver subsequent status change")
	}

	firstRev, secondRev := <-revisions, <-revisions
	if firstRev != 8 || secondRev != 16 {
		t.Fatalf("watch revisions = %d, %d; want 8, 16", firstRev, secondRev)
	}
	if got := getCalls.Load(); got != 1 {
		t.Fatalf("resync get calls = %d, want 1", got)
	}

	instance.cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watch did not stop after instance cancel")
	}
}

func TestWatchServiceKeyBacksOffOnConsecutiveRetriableCancellations(t *testing.T) {
	registry := &etcd{}
	instance := newWatchTestInstance()

	timestamps := make(chan time.Time, 3)
	var calls atomic.Int32
	factory := func(
		context.Context,
		string,
		...clientv3.OpOption,
	) clientv3.WatchChan {
		attempt := calls.Add(1)
		if attempt <= 3 {
			timestamps <- time.Now()
		}
		if attempt < 3 {
			ch := make(chan clientv3.WatchResponse, 1)
			ch <- clientv3.WatchResponse{Canceled: true}
			close(ch)
			return ch
		}
		return make(chan clientv3.WatchResponse)
	}
	unavailableErr := func(r clientv3.WatchResponse) error {
		if r.Canceled {
			return status.Error(codes.Unavailable, "unavailable")
		}
		return r.Err()
	}

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWithError(instance.ctx, instance, 5, factory, nil, unavailableErr)
		close(done)
	}()

	var ts [3]time.Time
	for i := range 3 {
		select {
		case ts[i] = <-timestamps:
		case <-time.After(2 * time.Second):
			instance.cancel()
			<-done
			t.Fatalf("timed out waiting for watch attempt %d", i+1)
		}
	}
	instance.cancel()
	<-done

	gap1 := ts[1].Sub(ts[0])
	gap2 := ts[2].Sub(ts[1])
	// 第 1 次退避 100ms，第 2 次退避应翻倍至 200ms，不得被错误重置为 100ms。
	if gap1 < 80*time.Millisecond || gap2 < 170*time.Millisecond {
		t.Fatalf("backoff gaps = (%v, %v), want (~100ms, ~200ms)", gap1, gap2)
	}
}

func TestNextWatchRetryDelay(t *testing.T) {
	tests := []struct {
		current time.Duration
		want    time.Duration
	}{
		{current: 100 * time.Millisecond, want: 200 * time.Millisecond},
		{current: 3 * time.Second, want: 5 * time.Second},
		{current: 5 * time.Second, want: 5 * time.Second},
	}

	for _, tt := range tests {
		if got := nextWatchRetryDelay(tt.current); got != tt.want {
			t.Fatalf("nextWatchRetryDelay(%s) = %s, want %s", tt.current, got, tt.want)
		}
	}
}

func TestHandleWatchEventsIgnoresInvalidMetadata(t *testing.T) {
	registry := &etcd{}
	instance := newWatchTestInstance()
	defer instance.cancel()
	called := false
	registry.OnStatusChange(func(metadata.ServiceMetadata) {
		called = true
	})

	registry.handleWatchEvents(instance, []*clientv3.Event{{
		Type: mvccpb.PUT,
		Kv:   &mvccpb.KeyValue{Value: []byte("{")},
	}})

	if called {
		t.Fatal("callback invoked for invalid metadata")
	}
}

func newWatchTestInstance() *serviceRegistryInstance {
	return newServiceRegistryInstance(
		context.Background(),
		"grpc",
		"10.0.0.1:3000",
		"users",
		metadata.ServiceRegisterMetadata{ServiceName: "users"},
	)
}

func watchResponse(
	t *testing.T,
	revision int64,
	meta metadata.ServiceMetadata,
) clientv3.WatchResponse {
	t.Helper()
	value, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return clientv3.WatchResponse{
		Header: etcdserverpb.ResponseHeader{Revision: revision},
		Events: []*clientv3.Event{{
			Type: mvccpb.PUT,
			Kv: &mvccpb.KeyValue{
				Value:       value,
				ModRevision: revision,
			},
		}},
	}
}

func getResponse(
	t *testing.T,
	revision int64,
	meta metadata.ServiceMetadata,
) *clientv3.GetResponse {
	t.Helper()
	value, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return &clientv3.GetResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: revision},
		Kvs: []*mvccpb.KeyValue{{
			Value:       value,
			ModRevision: revision,
		}},
	}
}
