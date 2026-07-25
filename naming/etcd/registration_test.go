package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/dysodeng/rpc/metadata"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type putRecord struct {
	key   string
	value string
}

type fakeRegistryClient struct {
	mu sync.Mutex

	nextLeaseID clientv3.LeaseID
	grants      int
	puts        []putRecord
	putErr      error
	keepAlives  map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse
	revokes     []clientv3.LeaseID
	watches     int
	watchCh     chan clientv3.WatchResponse
	closes      int
}

func newFakeRegistryClient() *fakeRegistryClient {
	return &fakeRegistryClient{
		nextLeaseID: 1,
		keepAlives:  make(map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse),
		watchCh:     make(chan clientv3.WatchResponse, 8),
	}
}

func (f *fakeRegistryClient) Grant(
	context.Context,
	int64,
) (*clientv3.LeaseGrantResponse, error) {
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
	f.mu.Unlock()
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

func (f *fakeRegistryClient) Status(
	context.Context,
	string,
) (*clientv3.StatusResponse, error) {
	return &clientv3.StatusResponse{}, nil
}

func (f *fakeRegistryClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

func (f *fakeRegistryClient) closeKeepAlives() {
	f.mu.Lock()
	channels := make([]chan *clientv3.LeaseKeepAliveResponse, 0, len(f.keepAlives))
	for id, ch := range f.keepAlives {
		channels = append(channels, ch)
		delete(f.keepAlives, id)
	}
	f.mu.Unlock()
	for _, ch := range channels {
		close(ch)
	}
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
		stopCh:         make(chan struct{}),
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

	client.closeKeepAlives()
	close(registry.stopCh)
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
