package rpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"

	"github.com/goairix/rpc/config"
	"github.com/goairix/rpc/metadata"
	"github.com/goairix/rpc/naming"
	gt "google.golang.org/grpc/interop/grpc_testing"
)

type shutdownRegistry struct {
	naming.Registry
	close func() error
}

func (r shutdownRegistry) Close() error { return r.close() }

func awaitShutdownTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case value := <-ch:
		return value
	case <-time.After(5 * time.Second):
		t.Error("timed out waiting for shutdown test")
		var zero T
		return zero
	}
}

// Start a real health RPC that completes only when released or canceled.
func activeHealthRPC(t *testing.T, registry naming.Registry) (Server, chan struct{}, <-chan error) {
	t.Helper()
	started, release := make(chan struct{}), make(chan struct{})
	hold := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		close(started)
		select {
		case <-release:
			return next(ctx, req)
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	srv := NewServer(&config.ServerConfig{}, registry, WithServerGrpcServerOption(grpc.ChainUnaryInterceptor(hold)))
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	native := srv.(*server).grpcServer
	go func() { _ = native.Serve(lis) }()
	t.Cleanup(native.Stop)
	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })
	done := make(chan error, 1)
	go func() {
		_, err := grpc_health_v1.NewHealthClient(conn).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
		done <- err
	}()
	awaitShutdownTest(t, started)
	return srv, release, done
}

func TestShutdownDrainsActiveRPC(t *testing.T) {
	closing := make(chan struct{})
	srv, release, rpcDone := activeHealthRPC(t, shutdownRegistry{close: func() error {
		close(closing)
		return nil
	}})
	stopped := make(chan error, 1)
	go func() { stopped <- srv.Shutdown(t.Context()) }()
	awaitShutdownTest(t, closing)
	close(release)
	if err := awaitShutdownTest(t, rpcDone); err != nil {
		t.Fatalf("in-flight RPC failed: %v", err)
	}
	if err := awaitShutdownTest(t, stopped); err != nil {
		t.Fatal(err)
	}
}

func TestShutdownDeadlineInterruptsRPCAndPreservesRegistryError(t *testing.T) {
	registryErr := errors.New("registry close failed")
	closing := make(chan struct{})
	srv, _, rpcDone := activeHealthRPC(t, shutdownRegistry{close: func() error {
		close(closing)
		return registryErr
	}})
	// A bounded caller can force a shutdown already started by a legacy caller.
	legacyDone := make(chan error, 1)
	go func() { legacyDone <- srv.Stop() }()
	awaitShutdownTest(t, closing)
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	err := srv.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, registryErr) {
		t.Fatalf("Shutdown() = %v, want deadline and registry errors", err)
	}
	if err := awaitShutdownTest(t, rpcDone); err == nil {
		t.Fatal("in-flight RPC succeeded after forced stop")
	}
	if err := awaitShutdownTest(t, legacyDone); !errors.Is(err, registryErr) {
		t.Fatalf("Stop() = %v, want registry error", err)
	}
}

func TestShutdownReturnsWhileRegistryCloseIsBlocked(t *testing.T) {
	registryErr := errors.New("late registry error")
	registryRelease := make(chan struct{})
	release := sync.OnceFunc(func() { close(registryRelease) })
	defer release()
	srv, _, rpcDone := activeHealthRPC(t, shutdownRegistry{close: func() error {
		<-registryRelease
		return registryErr
	}})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	done := make(chan error, 1)
	go func() { done <- srv.Shutdown(ctx) }()
	if err := awaitShutdownTest(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown() = %v, want canceled", err)
	}
	if err := awaitShutdownTest(t, rpcDone); err == nil {
		t.Fatal("blocked registry prevented RPC cancellation")
	}
	release()
	retryCtx, retryCancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer retryCancel()
	if err := Shutdown(retryCtx, srv); !errors.Is(err, registryErr) {
		t.Fatalf("second Shutdown() = %v, want late registry error", err)
	}
}

func TestShutdownRejectsNilServer(t *testing.T) {
	if err := Shutdown(t.Context(), nil); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Shutdown() = %v, want unsupported", err)
	}
}

type testService struct {
	gt.UnimplementedTestServiceServer
	metadata.UnimplementedServiceRegister
}

func (*testService) EmptyCall(context.Context, *gt.Empty) (*gt.Empty, error) { return &gt.Empty{}, nil }
func (*testService) RegisterMetadata() metadata.ServiceRegisterMetadata {
	return metadata.ServiceRegisterMetadata{ServiceName: "logical-name"}
}

type countingRegistry struct {
	shutdownRegistry
	published []string
}

func (r *countingRegistry) Register(name string, _ metadata.ServiceRegisterMetadata) error {
	r.published = append(r.published, name)
	return nil
}

func TestLegacyRegisterPublishesExactlyOnce(t *testing.T) {
	r := &countingRegistry{shutdownRegistry: shutdownRegistry{close: func() error { return nil }}}
	s := NewServer(&config.ServerConfig{}, r)
	defer s.Stop()
	if err := s.RegisterService(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}
	if len(r.published) != 1 || r.published[0] != "logical-name" {
		t.Fatalf("published %v", r.published)
	}
}

func TestLocalServerServesBoundRPCWithOptions(t *testing.T) {
	called := make(chan string, 1)
	intercept := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		called <- info.FullMethod
		return next(ctx, req)
	}
	s := NewLocalServer(&config.ServerConfig{}, WithServerGrpcServerOption(grpc.ChainUnaryInterceptor(intercept)))
	if err := s.Bind(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()
	serving := make(chan error, 1)
	go func() { serving <- s.ServeListener(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if err := s.Shutdown(ctx); err != nil {
			t.Error(err)
		}
	})
	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err = gt.NewTestServiceClient(conn).EmptyCall(ctx, &gt.Empty{}); err != nil {
		t.Fatal(err)
	}
	if got := awaitShutdownTest(t, called); got != gt.TestService_EmptyCall_FullMethodName {
		t.Fatalf("intercepted %q", got)
	}
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitShutdownTest(t, serving); err != nil {
		t.Fatal(err)
	}
}

func TestLocalBindRejectsInvalidRegistration(t *testing.T) {
	s := NewLocalServer(&config.ServerConfig{})
	var nilFunc func(grpc.ServiceRegistrar, gt.TestServiceServer)
	for _, register := range []any{42, nilFunc, func() {}, func(string, gt.TestServiceServer) {}, func(grpc.ServiceRegistrar, int) {}} {
		if err := s.Bind(&testService{}, register); err == nil {
			t.Fatalf("accepted %T", register)
		}
	}
	if err := s.Bind(nil, gt.RegisterTestServiceServer); err == nil {
		t.Fatal("accepted nil handler")
	}
}

func TestServerAllowsCustomUnaryInterceptorAndHealthNotServingOnShutdown(t *testing.T) {
	customCalled := false
	customUnary := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		customCalled = true
		return handler(ctx, req)
	}
	// 使用 grpc.UnaryInterceptor（非 Chain 版本）也不应与默认链冲突 panic。
	s := NewLocalServer(
		&config.ServerConfig{},
		WithServerGrpcServerOption(grpc.UnaryInterceptor(customUnary)),
		WithServerSanitizeErrors(true),
		WithServerLimits(1<<20, 1<<20, 64),
	)
	if err := s.Bind(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- s.ServeListener(lis) }()

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	hc := grpc_health_v1.NewHealthClient(conn)
	resp, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health check = %v, %v; want SERVING", resp, err)
	}
	if !customCalled {
		t.Fatal("custom UnaryInterceptor was not invoked")
	}

	// Shutdown 后健康状态应立刻切换为 NOT_SERVING。
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitShutdownTest(t, serving); err != nil {
		t.Fatal(err)
	}
	postResp, err := s.(*server).healthServer.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || postResp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("post-shutdown health = %v, %v; want NOT_SERVING", postResp, err)
	}
}
