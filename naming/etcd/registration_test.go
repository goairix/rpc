package etcd

import (
	"context"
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
