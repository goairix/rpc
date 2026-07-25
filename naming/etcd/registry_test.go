package etcd

import (
	"context"
	"encoding/json"
	"sync/atomic"
	"testing"
	"time"

	"github.com/dysodeng/rpc/metadata"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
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

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWith(instance.ctx, instance, 5, factory, nil)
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
