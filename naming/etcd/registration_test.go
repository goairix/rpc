package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/goairix/rpc/metadata"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type putRecord struct {
	key   string
	value string
}

type fakeRegistryClient struct {
	mu sync.Mutex

	nextLeaseID  clientv3.LeaseID
	grants       int
	grantStarted chan struct{}
	grantRelease chan struct{}
	puts         []putRecord
	putErr       error
	keepAlives   map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse
	revokes      []clientv3.LeaseID
	watches      int
	watchCh      chan clientv3.WatchResponse
	watchStarted chan struct{}
	watchRelease chan struct{}
	closes       int
}

func newFakeRegistryClient() *fakeRegistryClient {
	return &fakeRegistryClient{
		nextLeaseID: 1,
		keepAlives:  make(map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse),
		watchCh:     make(chan clientv3.WatchResponse, 8),
	}
}

func (f *fakeRegistryClient) Grant(
	ctx context.Context,
	_ int64,
) (*clientv3.LeaseGrantResponse, error) {
	f.mu.Lock()
	started, release := f.grantStarted, f.grantRelease
	f.mu.Unlock()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-release:
			return nil, errors.New("grant released")
		}
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.nextLeaseID
	f.nextLeaseID++
	f.grants++
	f.keepAlives[id] = make(chan *clientv3.LeaseKeepAliveResponse, 8)
	return &clientv3.LeaseGrantResponse{ID: id}, nil
}

func (f *fakeRegistryClient) Put(
	_ context.Context,
	key string,
	value string,
	_ ...clientv3.OpOption,
) (*clientv3.PutResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return nil, f.putErr
	}
	f.puts = append(f.puts, putRecord{key: key, value: value})
	return &clientv3.PutResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: int64(len(f.puts))},
	}, nil
}

func (f *fakeRegistryClient) KeepAlive(
	_ context.Context,
	id clientv3.LeaseID,
) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keepAlives[id], nil
}

func (f *fakeRegistryClient) Revoke(
	_ context.Context,
	id clientv3.LeaseID,
) (*clientv3.LeaseRevokeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokes = append(f.revokes, id)
	return &clientv3.LeaseRevokeResponse{}, nil
}

func (f *fakeRegistryClient) Watch(
	context.Context,
	string,
	...clientv3.OpOption,
) clientv3.WatchChan {
	f.mu.Lock()
	f.watches++
	started, release := f.watchStarted, f.watchRelease
	f.mu.Unlock()
	if started != nil {
		select {
		case started <- struct{}{}:
		default:
		}
	}
	if release != nil {
		<-release
	}
	return f.watchCh
}

func (f *fakeRegistryClient) Get(
	context.Context,
	string,
	...clientv3.OpOption,
) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 1},
	}, nil
}

func (f *fakeRegistryClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

func (f *fakeRegistryClient) snapshotPuts() []putRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]putRecord(nil), f.puts...)
}

func (f *fakeRegistryClient) expireLease(id clientv3.LeaseID) {
	f.mu.Lock()
	ch := f.keepAlives[id]
	delete(f.keepAlives, id)
	f.mu.Unlock()
	close(ch)
}

var _ registryClient = (*fakeRegistryClient)(nil)

func newTestRegistry(client registryClient) *etcd {
	ctx, cancel := context.WithCancel(context.Background())
	return &etcd{
		serviceAddress: "10.0.6.131:3000",
		namespace:      "grpc",
		lease:          5,
		dialTimeout:    time.Second,
		client:         client,
		ctx:            ctx,
		cancel:         cancel,
	}
}

func TestRegisterSameServiceIsIdempotent(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{
		ServiceName: "observability.TraceIngestionService",
		Version:     "v1.0.0",
	}

	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}

	client.mu.Lock()
	grants, puts := client.grants, len(client.puts)
	client.mu.Unlock()
	if grants != 1 || puts != 1 {
		t.Fatalf("grants = %d, puts = %d; want 1, 1", grants, puts)
	}

	if err := registry.Unregister(meta.ServiceName); err != nil {
		t.Fatal(err)
	}
}

func TestLeaseRecoveryKeepsServiceKeyAndInstanceID(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{
		ServiceName: "trace",
		Version:     "v1.0.0",
	}

	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}
	client.expireLease(1)
	waitFor(t, func() bool { return len(client.snapshotPuts()) == 2 })

	puts := client.snapshotPuts()
	if puts[0].key != puts[1].key {
		t.Fatalf("service key changed from %q to %q", puts[0].key, puts[1].key)
	}
	var first, second metadata.ServiceMetadata
	if err := json.Unmarshal([]byte(puts[0].value), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(puts[1].value), &second); err != nil {
		t.Fatal(err)
	}
	if first.InstanceID != second.InstanceID ||
		first.RegisterTime != second.RegisterTime {
		t.Fatalf("instance identity changed: first=%+v second=%+v", first, second)
	}

	if err := registry.Unregister(meta.ServiceName); err != nil {
		t.Fatal(err)
	}
}

func TestRegisterRevokesGrantedLeaseWhenPutFails(t *testing.T) {
	client := newFakeRegistryClient()
	client.putErr = errors.New("put failed")
	registry := newTestRegistry(client)

	err := registry.Register(
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	)
	if !errors.Is(err, client.putErr) {
		t.Fatalf("Register error = %v, want %v", err, client.putErr)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.revokes) != 1 || client.revokes[0] != 1 {
		t.Fatalf("revoked leases = %v, want [1]", client.revokes)
	}
}

func TestLeaseRecoveryUsesLatestWatchedMetadataWithoutStartingSecondWatch(
	t *testing.T,
) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{
		ServiceName: "trace",
		Version:     "v1.0.0",
	}
	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}

	updated := metadata.ServiceMetadata{
		ServiceName:  "trace",
		Version:      "v1.0.0",
		Address:      "10.0.6.131:3000",
		Weight:       35,
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 1,
		InstanceID:   "ignored-by-cache-update",
	}
	client.watchCh <- watchResponse(t, 2, updated)
	waitFor(t, func() bool {
		value, ok := registry.services.Load("trace")
		if !ok {
			return false
		}
		instance := value.(*serviceRegistryInstance)
		instance.mu.RLock()
		defer instance.mu.RUnlock()
		return instance.metadata.Weight == 35
	})

	client.expireLease(1)
	waitFor(t, func() bool { return len(client.snapshotPuts()) == 2 })
	puts := client.snapshotPuts()
	var recovered metadata.ServiceMetadata
	if err := json.Unmarshal([]byte(puts[1].value), &recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.Weight != 35 {
		t.Fatalf("recovered weight = %d, want 35", recovered.Weight)
	}
	if recovered.InstanceID == updated.InstanceID {
		t.Fatal("watch update replaced the stable instance ID")
	}

	client.mu.Lock()
	watches := client.watches
	client.mu.Unlock()
	if watches != 1 {
		t.Fatalf("watch calls = %d, want 1", watches)
	}
	if err := registry.Unregister("trace"); err != nil {
		t.Fatal(err)
	}
}

func TestUnregisterStopsRecoveryAndRemovesService(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{ServiceName: "trace"}
	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}

	if err := registry.Unregister(meta.ServiceName); err != nil {
		t.Fatal(err)
	}
	client.expireLease(1)
	time.Sleep(2 * leaseRetryInitialDelay)

	if got := len(client.snapshotPuts()); got != 1 {
		t.Fatalf("puts after unregister = %d, want 1", got)
	}
	if _, exists := registry.services.Load(meta.ServiceName); exists {
		t.Fatal("service still present after unregister")
	}
}

func TestCloseStopsServicesAndClosesClientOnce(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	for _, name := range []string{"trace", "metrics"} {
		if err := registry.Register(
			name,
			metadata.ServiceRegisterMetadata{ServiceName: name},
		); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := registry.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		}()
	}
	wg.Wait()

	client.mu.Lock()
	closes, revokes := client.closes, len(client.revokes)
	client.mu.Unlock()
	if closes != 1 {
		t.Fatalf("client closes = %d, want 1", closes)
	}
	if revokes != 2 {
		t.Fatalf("lease revokes = %d, want 2", revokes)
	}
	if err := registry.Register(
		"late",
		metadata.ServiceRegisterMetadata{ServiceName: "late"},
	); !errors.Is(err, errRegistryClosed) {
		t.Fatalf("late Register error = %v, want %v", err, errRegistryClosed)
	}
}

func TestConcurrentRegisterUnregisterAndClose(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	var wg sync.WaitGroup

	for i := range 20 {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			name := fmt.Sprintf("service-%d", index%3)
			err := registry.Register(
				name,
				metadata.ServiceRegisterMetadata{ServiceName: name},
			)
			if err != nil && !errors.Is(err, errRegistryClosed) {
				t.Errorf("Register(%q) error = %v", name, err)
				return
			}
			if err == nil {
				_ = registry.Unregister(name)
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = registry.Close()
	}()
	wg.Wait()
}

func TestStopInstanceRevokesLeaseInstalledByInFlightRecovery(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	instance := newServiceRegistryInstance(
		registry.ctx,
		registry.namespace,
		registry.serviceAddress,
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	)
	instance.replaceLease(1, func() {})

	releaseRecovery := make(chan struct{})
	instance.lifecycleWG.Add(1)
	go func() {
		defer instance.lifecycleWG.Done()
		<-releaseRecovery
		instance.replaceLease(2, func() {})
	}()

	stopDone := make(chan error, 1)
	go func() {
		stopDone <- registry.stopInstance(instance)
	}()

	deadline := time.Now().Add(20 * time.Millisecond)
	for time.Now().Before(deadline) {
		client.mu.Lock()
		revoked := len(client.revokes) > 0
		client.mu.Unlock()
		if revoked {
			break
		}
		time.Sleep(time.Millisecond)
	}

	close(releaseRecovery)
	if err := <-stopDone; err != nil {
		t.Fatal(err)
	}

	client.mu.Lock()
	revokes := append([]clientv3.LeaseID(nil), client.revokes...)
	client.mu.Unlock()
	if len(revokes) != 1 || revokes[0] != 2 {
		t.Fatalf("revoked leases = %v, want [2]", revokes)
	}
}

func TestStatusCallbackCanUnregisterService(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	if err := registry.Register(
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	); err != nil {
		t.Fatal(err)
	}

	callbackDone := make(chan error, 1)
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		callbackDone <- registry.Unregister(meta.ServiceName)
	})
	client.watchCh <- watchResponse(t, 2, metadata.ServiceMetadata{
		ServiceName: "trace",
		Status:      metadata.ServiceStatusDown,
	})

	select {
	case err := <-callbackDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(200 * time.Millisecond):
		t.Fatal("status callback deadlocked while unregistering its service")
	}
}

func TestStatusCallbacksAreDeliveredInOrder(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	if err := registry.Register(
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	); err != nil {
		t.Fatal(err)
	}

	firstStarted := make(chan struct{})
	secondStarted := make(chan struct{})
	releaseFirst := make(chan struct{})
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		switch meta.Weight {
		case 10:
			close(firstStarted)
			<-releaseFirst
		case 20:
			close(secondStarted)
		}
	})

	client.watchCh <- watchResponse(t, 2, metadata.ServiceMetadata{
		ServiceName: "trace",
		Weight:      10,
		Status:      metadata.ServiceStatusUp,
	})
	<-firstStarted
	client.watchCh <- watchResponse(t, 3, metadata.ServiceMetadata{
		ServiceName: "trace",
		Weight:      20,
		Status:      metadata.ServiceStatusUp,
	})

	select {
	case <-secondStarted:
		close(releaseFirst)
		t.Fatal("second callback started before the first callback finished")
	case <-time.After(30 * time.Millisecond):
	}
	close(releaseFirst)
	select {
	case <-secondStarted:
	case <-time.After(time.Second):
		t.Fatal("second callback was not delivered")
	}

	if err := registry.Unregister("trace"); err != nil {
		t.Fatal(err)
	}
}

func TestUnregisterUnblocksFullStatusChangeQueue(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	if err := registry.Register(
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	); err != nil {
		t.Fatal(err)
	}
	value, ok := registry.services.Load("trace")
	if !ok {
		t.Fatal("registered service was not stored")
	}
	instance := value.(*serviceRegistryInstance)

	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		if meta.Weight == 1 {
			close(callbackStarted)
			<-releaseCallback
		}
	})
	registry.handleWatchEvents(instance, watchResponse(
		t,
		2,
		metadata.ServiceMetadata{
			ServiceName: "trace",
			Weight:      1,
			Status:      metadata.ServiceStatusUp,
		},
	).Events)
	<-callbackStarted

	for index := range cap(instance.statusChanges) {
		registry.handleWatchEvents(instance, watchResponse(
			t,
			int64(index+3),
			metadata.ServiceMetadata{
				ServiceName: "trace",
				Weight:      index + 2,
				Status:      metadata.ServiceStatusUp,
			},
		).Events)
	}

	enqueueDone := make(chan struct{})
	go func() {
		registry.handleWatchEvents(instance, watchResponse(
			t,
			int64(cap(instance.statusChanges)+3),
			metadata.ServiceMetadata{
				ServiceName: "trace",
				Weight:      cap(instance.statusChanges) + 2,
				Status:      metadata.ServiceStatusUp,
			},
		).Events)
		close(enqueueDone)
	}()
	select {
	case <-enqueueDone:
		close(releaseCallback)
		t.Fatal("status change enqueue did not block when the queue was full")
	case <-time.After(30 * time.Millisecond):
	}

	if err := registry.Unregister("trace"); err != nil {
		close(releaseCallback)
		t.Fatal(err)
	}
	select {
	case <-enqueueDone:
	case <-time.After(time.Second):
		close(releaseCallback)
		t.Fatal("canceling the instance did not unblock status change enqueue")
	}
	close(releaseCallback)
}

func TestUnregisterWaitsForWatchLoopToExit(t *testing.T) {
	client := newFakeRegistryClient()
	client.watchStarted = make(chan struct{}, 1)
	client.watchRelease = make(chan struct{})
	registry := newTestRegistry(client)
	if err := registry.Register(
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	); err != nil {
		t.Fatal(err)
	}
	<-client.watchStarted

	unregisterDone := make(chan error, 1)
	go func() {
		unregisterDone <- registry.Unregister("trace")
	}()

	select {
	case err := <-unregisterDone:
		close(client.watchRelease)
		if err != nil {
			t.Fatal(err)
		}
		t.Fatal("Unregister returned before the watch loop exited")
	case <-time.After(30 * time.Millisecond):
	}

	close(client.watchRelease)
	select {
	case err := <-unregisterDone:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Unregister did not finish after the watch loop exited")
	}
}

func TestCloseDoesNotBlockBehindUnavailableRegister(t *testing.T) {
	client := newFakeRegistryClient()
	client.grantStarted = make(chan struct{}, 1)
	client.grantRelease = make(chan struct{})
	registry := newTestRegistry(client)
	registry.dialTimeout = 30 * time.Millisecond

	registerDone := make(chan error, 1)
	go func() {
		registerDone <- registry.Register(
			"trace",
			metadata.ServiceRegisterMetadata{ServiceName: "trace"},
		)
	}()
	<-client.grantStarted

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- registry.Close()
	}()

	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatal(err)
		}
		if err := <-registerDone; !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Register error = %v, want context deadline exceeded", err)
		}
	case <-time.After(200 * time.Millisecond):
		close(client.grantRelease)
		<-registerDone
		<-closeDone
		t.Fatal("Close blocked behind an unavailable Register call")
	}
}

func TestStatusCallbackCannotMutateCachedRegistrationMetadata(t *testing.T) {
	registry := &etcd{}
	instance := newServiceRegistryInstance(
		context.Background(),
		"grpc",
		"10.0.6.131:3000",
		"trace",
		metadata.ServiceRegisterMetadata{ServiceName: "trace"},
	)
	defer instance.cancel()
	go registry.dispatchStatusChanges(instance)

	callbackDone := make(chan struct{}, 1)
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		meta.Tags[0] = "mutated"
		meta.Properties["owner"] = "mutated"
		callbackDone <- struct{}{}
	})
	response := watchResponse(t, 2, metadata.ServiceMetadata{
		ServiceName: "trace",
		Address:     "10.0.6.131:3000",
		Weight:      35,
		Status:      metadata.ServiceStatusUp,
		Tags:        []string{"observability"},
		Properties:  map[string]string{"owner": "platform"},
	})
	registry.handleWatchEvents(instance, response.Events)
	select {
	case <-callbackDone:
	case <-time.After(time.Second):
		t.Fatal("status callback was not invoked")
	}

	value, err := instance.metadataBytes()
	if err != nil {
		t.Fatal(err)
	}
	var cached metadata.ServiceMetadata
	if err := json.Unmarshal(value, &cached); err != nil {
		t.Fatal(err)
	}
	if cached.Tags[0] != "observability" {
		t.Fatalf("cached tag = %q, want observability", cached.Tags[0])
	}
	if cached.Properties["owner"] != "platform" {
		t.Fatalf(
			"cached owner = %q, want platform",
			cached.Properties["owner"],
		)
	}
}

func TestRegisterUsesCustomWeightAndDeepCopiesProperties(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	props := map[string]string{
		"lane": "canary",
		"zone": "cn-east-1",
	}
	tags := []string{"v2", "grpc"}
	meta := metadata.ServiceRegisterMetadata{
		ServiceName: "order",
		Version:     "v2.0.0",
		Env:         "prod",
		Weight:      75,
		Tags:        tags,
		Properties:  props,
	}

	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = registry.Unregister(meta.ServiceName) })

	// 注册后修改调用方 map/slice 不应污染已注册元数据。
	props["lane"] = "mutated"
	tags[0] = "mutated"

	puts := client.snapshotPuts()
	if len(puts) != 1 {
		t.Fatalf("puts len = %d, want 1", len(puts))
	}
	var stored metadata.ServiceMetadata
	if err := json.Unmarshal([]byte(puts[0].value), &stored); err != nil {
		t.Fatal(err)
	}
	if stored.Weight != 75 {
		t.Fatalf("stored weight = %d, want 75", stored.Weight)
	}
	if stored.Properties["lane"] != "canary" || stored.Properties["zone"] != "cn-east-1" {
		t.Fatalf("stored properties = %v, want lane=canary zone=cn-east-1", stored.Properties)
	}
	if len(stored.Tags) != 2 || stored.Tags[0] != "v2" {
		t.Fatalf("stored tags = %v, want [v2 grpc]", stored.Tags)
	}
}

func TestRegisterDefaultsWeightAndEmptyProperties(t *testing.T) {
	for _, weight := range []int{0, -10} {
		client := newFakeRegistryClient()
		registry := newTestRegistry(client)
		name := fmt.Sprintf("svc-%d", weight)
		if err := registry.Register(name, metadata.ServiceRegisterMetadata{
			ServiceName: name,
			Weight:      weight,
		}); err != nil {
			t.Fatal(err)
		}
		_ = registry.Unregister(name)

		puts := client.snapshotPuts()
		var stored metadata.ServiceMetadata
		if err := json.Unmarshal([]byte(puts[0].value), &stored); err != nil {
			t.Fatal(err)
		}
		if stored.Weight != 100 {
			t.Fatalf("weight(%d) stored as %d, want 100", weight, stored.Weight)
		}
		if stored.Properties == nil || len(stored.Properties) != 0 {
			t.Fatalf("stored properties = %#v, want non-nil empty map", stored.Properties)
		}
	}
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}
