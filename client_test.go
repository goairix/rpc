package rpc

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goairix/rpc/breaker"
	"github.com/goairix/rpc/naming"
	"github.com/goairix/rpc/naming/static"
	"github.com/goairix/rpc/retry"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	gt "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/status"
)

type failingTestService struct {
	gt.UnimplementedTestServiceServer
	err error
}

func (s *failingTestService) EmptyCall(context.Context, *gt.Empty) (*gt.Empty, error) {
	if s.err != nil {
		return nil, s.err
	}
	return &gt.Empty{}, nil
}

func startLocalTestServer(t *testing.T, svc gt.TestServiceServer) string {
	t.Helper()
	srv, err := NewServer()
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterService[gt.TestServiceServer](srv, gt.RegisterTestServiceServer, svc); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.ServeListener(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	})
	return lis.Addr().String()
}

func TestNewClientRequiresExplicitTransportSecurity(t *testing.T) {
	if _, err := NewClient(); !errors.Is(err, ErrNoTransportSecurity) {
		t.Fatalf("NewClient() err = %v, want ErrNoTransportSecurity", err)
	}
	if _, err := NewClient(WithTLS(nil)); !errors.Is(err, ErrNilTransportCredentials) {
		t.Fatalf("NewClient(WithTLS(nil)) err = %v, want ErrNilTransportCredentials", err)
	}
}

func TestClientDefaultBreakerIsolatesServices(t *testing.T) {
	addrA := startLocalTestServer(t, &failingTestService{err: status.Error(codes.Unavailable, "service-a down")})
	addrB := startLocalTestServer(t, &failingTestService{})

	disc := static.New(map[string][]naming.Instance{
		"service-a": {{ID: "a1", ServiceName: "service-a", Address: addrA, Status: naming.StatusUp, Weight: 100}},
		"service-b": {{ID: "b1", ServiceName: "service-b", Address: addrB, Status: naming.StatusUp, Weight: 100}},
	})
	defer disc.Close()

	cli, err := NewClient(
		WithInsecure(),
		WithDiscovery(disc),
		WithLB(WeightedRoundRobin),
		WithDefaultBreaker(breaker.WithFailureThreshold(1), breaker.WithTimeout(time.Hour)),
		WithDefaultTimeout(3*time.Second),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	connA, err := cli.Conn("service-a")
	if err != nil {
		t.Fatal(err)
	}
	connB, err := cli.Conn("service-b")
	if err != nil {
		t.Fatal(err)
	}

	// service-a 失败 1 次后熔断打开
	if _, err := gt.NewTestServiceClient(connA).EmptyCall(context.Background(), &gt.Empty{}); status.Code(err) != codes.Unavailable {
		t.Fatalf("first service-a call err = %v, want Unavailable", err)
	}
	if _, err := gt.NewTestServiceClient(connA).EmptyCall(context.Background(), &gt.Empty{}); !breaker.IsCircuitOpen(err) {
		t.Fatalf("second service-a call err = %v, want ErrCircuitOpen", err)
	}

	// service-b 必须拥有独立熔断器，完全不受 service-a 熔断影响
	if _, err := gt.NewTestServiceClient(connB).EmptyCall(context.Background(), &gt.Empty{}); err != nil {
		t.Fatalf("service-b call failed after service-a tripped: %v", err)
	}
}

func TestClientDialAddressSupportsDirectAndDNSWithoutDiscovery(t *testing.T) {
	addr := startLocalTestServer(t, &failingTestService{})

	cli, err := NewClient(WithInsecure(), WithDefaultTimeout(3*time.Second))
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	// 未配置 Discovery 时 Conn 必须明确报错
	if _, err := cli.Conn("users"); !errors.Is(err, ErrNoDiscovery) {
		t.Fatalf("Conn without discovery err = %v, want ErrNoDiscovery", err)
	}

	// 裸地址直连
	conn, err := cli.DialAddress(addr)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gt.NewTestServiceClient(conn).EmptyCall(context.Background(), &gt.Empty{}); err != nil {
		t.Fatalf("direct EmptyCall err = %v", err)
	}

	// dns:/// 目标（对应 K8s Headless Service 用法）
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	dnsConn, err := cli.DialAddress("dns:///127.0.0.1:" + port)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := gt.NewTestServiceClient(dnsConn).EmptyCall(context.Background(), &gt.Empty{}); err != nil {
		t.Fatalf("dns EmptyCall err = %v", err)
	}
}

func TestClientPoolDedupSelfHealRemoveAndClose(t *testing.T) {
	addr := startLocalTestServer(t, &failingTestService{})
	disc := static.New(map[string][]naming.Instance{
		"users": {{ID: "u1", ServiceName: "users", Address: addr, Status: naming.StatusUp}},
	})
	defer disc.Close()

	cli, err := NewClient(WithInsecure(), WithDiscovery(disc))
	if err != nil {
		t.Fatal(err)
	}

	const workers = 16
	conns := make([]*grpc.ClientConn, workers)
	var wg sync.WaitGroup
	for i := range workers {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			c, err := cli.Conn("users")
			if err != nil {
				t.Errorf("worker %d err = %v", idx, err)
				return
			}
			conns[idx] = c
		}(i)
	}
	wg.Wait()
	for i := 1; i < workers; i++ {
		if conns[i] != conns[0] {
			t.Fatalf("concurrent Conn returned distinct connections")
		}
	}

	// 外部误关闭连接后自动自愈重建
	if err := conns[0].Close(); err != nil {
		t.Fatal(err)
	}
	rebuilt, err := cli.Conn("users")
	if err != nil || rebuilt == conns[0] || rebuilt.GetState() == connectivity.Shutdown {
		t.Fatalf("expected rebuilt conn, got %p (%v)", rebuilt, err)
	}

	if err := cli.Remove("users"); err != nil {
		t.Fatal(err)
	}
	if rebuilt.GetState() != connectivity.Shutdown {
		t.Fatalf("removed conn state = %v, want Shutdown", rebuilt.GetState())
	}

	if err := cli.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := cli.Conn("users"); !errors.Is(err, ErrClientClosed) {
		t.Fatalf("Conn after Close err = %v, want ErrClientClosed", err)
	}
}

func TestClientTLS(t *testing.T) {
	srv := grpc.NewServer()
	healthpb.RegisterHealthServer(srv, health.NewServer())
	ts := httptest.NewUnstartedServer(srv)
	ts.EnableHTTP2 = true
	ts.StartTLS()
	t.Cleanup(ts.Close)

	roots := x509.NewCertPool()
	roots.AddCert(ts.Certificate())
	creds := credentials.NewClientTLSFromCert(roots, "127.0.0.1")

	disc := static.New(map[string][]naming.Instance{
		"secure.Svc": {{ID: "s1", ServiceName: "secure.Svc", Address: ts.Listener.Addr().String(), Status: naming.StatusUp}},
	})
	defer disc.Close()

	cli, err := NewClient(WithTLS(creds), WithDiscovery(disc))
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	conn, err := cli.Conn("secure.Svc")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
}

func TestDialOptionsNilDisablesRetryAndBreaker(t *testing.T) {
	var attempts atomic.Int32
	srv, err := NewServer(WithGRPCOptions(grpc.UnaryInterceptor(func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, _ grpc.UnaryHandler) (any, error) {
		attempts.Add(1)
		return nil, status.Error(codes.Unavailable, "transient failure")
	})))
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.ServeListener(lis) }()
	t.Cleanup(func() { _ = srv.Shutdown(context.Background()) })

	var factoryCalls atomic.Int32
	cli, err := NewClient(
		WithInsecure(),
		WithRetry(&retry.Policy{MaxAttempts: 3, InitialBackoff: time.Millisecond, MaxBackoff: 5 * time.Millisecond}),
		WithBreakerFactory(func(string) breaker.CircuitBreaker {
			factoryCalls.Add(1)
			return breaker.NewCircuitBreaker(breaker.WithFailureThreshold(1))
		}),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer cli.Close()

	conn, err := cli.DialAddress(lis.Addr().String(), WithDialRetry(nil), WithDialBreaker(nil))
	if err != nil {
		t.Fatal(err)
	}
	hc := healthpb.NewHealthClient(conn)

	// 连续调用 2 次：若重试未禁用会看到 6 次尝试；若熔断未禁用第 2 次会返回 ErrCircuitOpen 且 factoryCalls > 0
	for i := range 2 {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
		_, callErr := hc.Check(ctx, &healthpb.HealthCheckRequest{})
		cancel()
		if status.Code(callErr) != codes.Unavailable || breaker.IsCircuitOpen(callErr) {
			t.Fatalf("call %d err = %v, want direct Unavailable without breaker open", i, callErr)
		}
	}
	if got := attempts.Load(); got != 2 {
		t.Fatalf("server attempts = %d, want 2 (retry must be disabled)", got)
	}
	if got := factoryCalls.Load(); got != 0 {
		t.Fatalf("breakerFactory calls = %d, want 0 (breaker must be disabled)", got)
	}
}
