package rpc

import (
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

type countingDiscovery struct {
	inner ServiceDiscovery
	calls atomic.Int32
}

func (c *countingDiscovery) ServiceConn(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error) {
	c.calls.Add(1)
	return c.inner.ServiceConn(serviceName, opts...)
}

func TestClientPoolCachesAndClosesConns(t *testing.T) {
	builder := &recordingResolverBuilder{built: make(chan string, 8)}
	cd := &countingDiscovery{inner: NewServiceDiscovery(builder)}
	pool := NewClientPool(cd, WithServiceDiscoveryLB(RoundRobin))

	// Concurrent Get calls for the same serviceName must create only one ClientConn.
	const workers = 16
	conns := make([]*grpc.ClientConn, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	for i := 0; i < workers; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			conns[idx], errs[idx] = pool.Get("passport.AccountService")
		}(i)
	}
	wg.Wait()

	for i := 0; i < workers; i++ {
		if errs[i] != nil {
			t.Fatalf("worker %d err = %v", i, errs[i])
		}
		if conns[i] == nil || conns[i] != conns[0] {
			t.Fatalf("worker %d got distinct conn %p, want %p", i, conns[i], conns[0])
		}
	}
	if got := cd.calls.Load(); got != 1 {
		t.Fatalf("ServiceConn called %d times, want 1", got)
	}

	// Distinct serviceName gets a distinct ClientConn.
	other, err := pool.Get("order.OrderService")
	if err != nil {
		t.Fatal(err)
	}
	if other == conns[0] {
		t.Fatal("distinct service names reused the same ClientConn")
	}
	if got := cd.calls.Load(); got != 2 {
		t.Fatalf("ServiceConn called %d times, want 2", got)
	}

	// Remove closes and evicts the targeted connection, allowing a fresh dial.
	if err := pool.Remove("order.OrderService"); err != nil {
		t.Fatal(err)
	}
	if other.GetState() != connectivity.Shutdown {
		t.Fatalf("removed conn state = %v, want Shutdown", other.GetState())
	}
	recreated, err := pool.Get("order.OrderService")
	if err != nil {
		t.Fatal(err)
	}
	if recreated == other {
		t.Fatal("expected a new ClientConn after Remove")
	}

	// Close shuts down all remaining cached connections and rejects subsequent Get calls.
	if err := pool.Close(); err != nil {
		t.Fatal(err)
	}
	if conns[0].GetState() != connectivity.Shutdown || recreated.GetState() != connectivity.Shutdown {
		t.Fatalf("pool.Close did not shut down cached conns: %v / %v", conns[0].GetState(), recreated.GetState())
	}
	if _, err := pool.Get("passport.AccountService"); !errors.Is(err, ErrClientPoolClosed) {
		t.Fatalf("Get after Close err = %v, want ErrClientPoolClosed", err)
	}
	// Close is idempotent.
	if err := pool.Close(); err != nil {
		t.Fatalf("second Close err = %v", err)
	}
}

func TestClientPoolValidation(t *testing.T) {
	pool := NewClientPool(nil)
	for _, bad := range []string{"", "  ", "a/b", ".", "..", "passport service"} {
		if _, err := pool.Get(bad); !errors.Is(err, ErrInvalidServiceName) {
			t.Errorf("Get(%q) err = %v, want ErrInvalidServiceName", bad, err)
		}
	}
	if _, err := pool.Get("passport.AccountService"); !errors.Is(err, ErrNilDiscovery) {
		t.Fatalf("Get with nil discovery err = %v, want ErrNilDiscovery", err)
	}
}

type blockingDiscovery struct {
	started chan struct{}
	release chan struct{}
	inner   ServiceDiscovery
}

func (b *blockingDiscovery) ServiceConn(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error) {
	close(b.started)
	<-b.release
	return b.inner.ServiceConn(serviceName, opts...)
}

func TestClientPoolConcurrentGetAndClose(t *testing.T) {
	builder := &recordingResolverBuilder{built: make(chan string, 4)}
	bd := &blockingDiscovery{
		started: make(chan struct{}),
		release: make(chan struct{}),
		inner:   NewServiceDiscovery(builder),
	}
	pool := NewClientPool(bd)

	errCh := make(chan error, 1)
	go func() {
		_, err := pool.Get("passport.AccountService")
		errCh <- err
	}()

	<-bd.started
	// Concurrent Close calls while a Get is in flight must complete safely without deadlocking.
	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := pool.Close(); err != nil {
				t.Errorf("concurrent Close err = %v", err)
			}
		}()
	}
	wg.Wait()
	close(bd.release)

	if err := <-errCh; !errors.Is(err, ErrClientPoolClosed) {
		t.Fatalf("in-flight Get after Close err = %v, want ErrClientPoolClosed", err)
	}
}

func TestClientPoolRebuildsExternallyClosedConn(t *testing.T) {
	builder := &recordingResolverBuilder{built: make(chan string, 4)}
	cd := &countingDiscovery{inner: NewServiceDiscovery(builder)}
	pool := NewClientPool(cd)
	defer func() { _ = pool.Close() }()

	first, err := pool.Get("order.OrderService")
	if err != nil {
		t.Fatal(err)
	}
	// 模拟调用方误关闭缓存连接
	if err := first.Close(); err != nil {
		t.Fatal(err)
	}
	second, err := pool.Get("order.OrderService")
	if err != nil {
		t.Fatal(err)
	}
	if second == first || second.GetState() == connectivity.Shutdown {
		t.Fatalf("expected fresh ClientConn after external Close, got %p (%v)", second, second.GetState())
	}
	if got := cd.calls.Load(); got != 2 {
		t.Fatalf("ServiceConn calls = %d, want 2", got)
	}
}

func TestClientPoolRemoveSupersedesInFlightDial(t *testing.T) {
	builder := &recordingResolverBuilder{built: make(chan string, 4)}
	firstStarted := make(chan struct{})
	firstRelease := make(chan struct{})
	var calls atomic.Int32
	disc := &funcDiscovery{fn: func(name string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error) {
		if calls.Add(1) == 1 {
			close(firstStarted)
			<-firstRelease
		}
		return NewServiceDiscovery(builder).ServiceConn(name, opts...)
	}}
	pool := NewClientPool(disc)
	defer func() { _ = pool.Close() }()

	type result struct {
		conn *grpc.ClientConn
		err  error
	}
	resCh := make(chan result, 1)
	go func() {
		conn, err := pool.Get("order.OrderService")
		resCh <- result{conn: conn, err: err}
	}()

	<-firstStarted
	// 在建连尚未完成时 Remove，不应将旧建连结果写回缓存
	if err := pool.Remove("order.OrderService"); err != nil {
		t.Fatal(err)
	}
	close(firstRelease)

	res := <-resCh
	if res.err != nil {
		t.Fatalf("Get err = %v", res.err)
	}
	if res.conn == nil || res.conn.GetState() == connectivity.Shutdown {
		t.Fatalf("Get returned unusable conn: %v", res.conn)
	}
	if got := calls.Load(); got != 2 {
		t.Fatalf("ServiceConn calls = %d, want 2 (redialed after Remove)", got)
	}
}

type funcDiscovery struct {
	fn func(string, ...ServiceDiscoveryOption) (*grpc.ClientConn, error)
}

func (f *funcDiscovery) ServiceConn(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error) {
	return f.fn(serviceName, opts...)
}
