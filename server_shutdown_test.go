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
	mu           sync.Mutex
	published    []string
	unregistered []string
	onRegister   func(name string, meta metadata.ServiceRegisterMetadata) error
}

func (r *countingRegistry) Register(name string, meta metadata.ServiceRegisterMetadata) error {
	r.mu.Lock()
	cb := r.onRegister
	r.mu.Unlock()
	if cb != nil {
		if err := cb(name, meta); err != nil {
			return err
		}
	}
	r.mu.Lock()
	r.published = append(r.published, name)
	r.mu.Unlock()
	return nil
}

func (r *countingRegistry) Unregister(name string) error {
	r.mu.Lock()
	r.unregistered = append(r.unregistered, name)
	r.mu.Unlock()
	return nil
}

func (r *countingRegistry) snapshotPublished() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.published...)
}

func (r *countingRegistry) snapshotUnregistered() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.unregistered...)
}

func TestLegacyRegisterPublishesExactlyOnce(t *testing.T) {
	r := &countingRegistry{shutdownRegistry: shutdownRegistry{close: func() error { return nil }}}
	s := NewServer(&config.ServerConfig{}, r)
	if err := s.RegisterService(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}
	if got := r.snapshotPublished(); len(got) != 0 {
		t.Fatalf("published before ServeListener = %v, want empty", got)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- s.(*server).ServeListener(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
		<-serving
	})

	deadline := time.Now().Add(2 * time.Second)
	for len(r.snapshotPublished()) == 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	got := r.snapshotPublished()
	if len(got) != 1 || got[0] != "logical-name" {
		t.Fatalf("published %v, want [logical-name]", got)
	}
}

func TestRegisterServiceDefersPublishUntilListenReady(t *testing.T) {
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	dialErrCh := make(chan error, 1)
	r := &countingRegistry{
		shutdownRegistry: shutdownRegistry{close: func() error { return nil }},
		onRegister: func(string, metadata.ServiceRegisterMetadata) error {
			conn, dialErr := net.DialTimeout("tcp", lis.Addr().String(), time.Second)
			if dialErr == nil {
				_ = conn.Close()
			}
			dialErrCh <- dialErr
			return nil
		},
	}

	s := NewServer(&config.ServerConfig{}, r)
	if err := s.RegisterService(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}
	// ServeListener 之前不得触发 registry.Register。
	if got := r.snapshotPublished(); len(got) != 0 {
		t.Fatalf("published before ServeListener = %v, want empty", got)
	}

	serving := make(chan error, 1)
	go func() { serving <- s.(*server).ServeListener(lis) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer cancel()
		_ = s.Shutdown(ctx)
		<-serving
	})

	if dialErr := awaitShutdownTest(t, dialErrCh); dialErr != nil {
		t.Fatalf("dial listener inside registry.Register failed: %v", dialErr)
	}
	if got := r.snapshotPublished(); len(got) != 1 || got[0] != "logical-name" {
		t.Fatalf("published = %v, want [logical-name]", got)
	}

	// 验证命名服务健康状态已置为 SERVING。
	resp, err := s.(*server).healthServer.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: "logical-name"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health check = %v, %v; want SERVING", resp, err)
	}
}

type namedService struct {
	metadata.UnimplementedServiceRegister
	name string
}

func (n *namedService) RegisterMetadata() metadata.ServiceRegisterMetadata {
	return metadata.ServiceRegisterMetadata{ServiceName: n.name}
}

func TestServeListenerRollsBackOnRegisterFailure(t *testing.T) {
	registerErr := errors.New("etcd unavailable")
	r := &countingRegistry{
		shutdownRegistry: shutdownRegistry{close: func() error { return nil }},
		onRegister: func(name string, _ metadata.ServiceRegisterMetadata) error {
			if name == "svc-2" {
				return registerErr
			}
			return nil
		},
	}
	s := NewServer(&config.ServerConfig{}, r)
	noopRegister := func(*grpc.Server, *namedService) {}
	if err := s.RegisterService(&namedService{name: "svc-1"}, noopRegister); err != nil {
		t.Fatal(err)
	}
	if err := s.RegisterService(&namedService{name: "svc-2"}, noopRegister); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	if err := s.(*server).ServeListener(lis); !errors.Is(err, registerErr) {
		t.Fatalf("ServeListener() = %v, want %v", err, registerErr)
	}

	if unreg := r.snapshotUnregistered(); len(unreg) != 1 || unreg[0] != "svc-1" {
		t.Fatalf("unregistered = %v, want [svc-1]", unreg)
	}
	resp, err := s.(*server).healthServer.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: "svc-1"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("rolled back health status = %v, %v; want NOT_SERVING", resp, err)
	}
	if _, acceptErr := lis.Accept(); acceptErr == nil {
		t.Fatal("listener remained open after ServeListener register failure")
	}
}

func TestServeListenerSkipsPublishAfterDrain(t *testing.T) {
	r := &countingRegistry{shutdownRegistry: shutdownRegistry{close: func() error { return nil }}}
	s := NewServer(&config.ServerConfig{}, r)
	if err := s.RegisterService(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}
	if err := Drain(t.Context(), s); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- s.(*server).ServeListener(lis) }()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := s.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	_ = awaitShutdownTest(t, serving)

	if got := r.snapshotPublished(); len(got) != 0 {
		t.Fatalf("published after Drain = %v, want empty", got)
	}
}

type closeTrackingListener struct {
	net.Listener
	closeOnce sync.Once
	closedAt  chan time.Time
}

func (l *closeTrackingListener) Close() error {
	l.closeOnce.Do(func() {
		l.closedAt <- time.Now()
	})
	return l.Listener.Close()
}

func TestShutdownDrainDelayStartsAfterRegistryClose(t *testing.T) {
	closeReturnedAt := make(chan time.Time, 1)
	r := shutdownRegistry{
		close: func() error {
			time.Sleep(200 * time.Millisecond)
			closeReturnedAt <- time.Now()
			return nil
		},
	}
	srv := NewServer(&config.ServerConfig{}, r, WithServerShutdownDrainDelay(300*time.Millisecond))
	rawLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lis := &closeTrackingListener{Listener: rawLis, closedAt: make(chan time.Time, 1)}
	serving := make(chan error, 1)
	go func() { serving <- srv.(*server).ServeListener(lis) }()

	// 确保 Serve 已开始监听。
	conn, err := net.DialTimeout("tcp", lis.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	_ = conn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitShutdownTest(t, serving); err != nil {
		t.Fatal(err)
	}

	gracefulStopAt := awaitShutdownTest(t, lis.closedAt)
	gap := gracefulStopAt.Sub(awaitShutdownTest(t, closeReturnedAt))
	if gap < 300*time.Millisecond {
		t.Fatalf("GracefulStop started %v after registry.Close returned, want >= 300ms", gap)
	}
}

func TestPreDrainReducesRemainingShutdownDelayAndIsIdempotent(t *testing.T) {
	var closeCalls int
	var closeMu sync.Mutex
	registered := make(chan struct{}, 1)
	r := &countingRegistry{
		shutdownRegistry: shutdownRegistry{
			close: func() error {
				closeMu.Lock()
				closeCalls++
				closeMu.Unlock()
				time.Sleep(50 * time.Millisecond)
				return nil
			},
		},
		onRegister: func(string, metadata.ServiceRegisterMetadata) error {
			select {
			case registered <- struct{}{}:
			default:
			}
			return nil
		},
	}
	srv := NewServer(&config.ServerConfig{}, r, WithServerShutdownDrainDelay(300*time.Millisecond))
	if err := srv.RegisterService(&testService{}, gt.RegisterTestServiceServer); err != nil {
		t.Fatal(err)
	}
	rawLis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	lis := &closeTrackingListener{Listener: rawLis, closedAt: make(chan time.Time, 1)}
	serving := make(chan error, 1)
	go func() { serving <- srv.(*server).ServeListener(lis) }()

	awaitShutdownTest(t, registered)

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// 先执行 Drain：应置 NOT_SERVING 并关闭注册中心，但不关闭监听端口也不中断 RPC。
	if err := Drain(t.Context(), srv); err != nil {
		t.Fatal(err)
	}
	// 再次调用 Drain 应幂等。
	if err := Drain(t.Context(), srv); err != nil {
		t.Fatal(err)
	}
	closeMu.Lock()
	gotCalls := closeCalls
	closeMu.Unlock()
	if gotCalls != 1 {
		t.Fatalf("registry.Close calls = %d, want 1", gotCalls)
	}

	hc := grpc_health_v1.NewHealthClient(conn)
	resp, err := hc.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: "logical-name"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("health after Drain = %v, %v; want NOT_SERVING", resp, err)
	}
	if _, err := gt.NewTestServiceClient(conn).EmptyCall(t.Context(), &gt.Empty{}); err != nil {
		t.Fatalf("RPC after Drain failed: %v", err)
	}

	// 经过 200ms 后再调用 Shutdown，应仅补足约 100ms 剩余静默窗口。
	time.Sleep(200 * time.Millisecond)
	shutdownStartedAt := time.Now()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	if err := awaitShutdownTest(t, serving); err != nil {
		t.Fatal(err)
	}
	gracefulStopAt := awaitShutdownTest(t, lis.closedAt)
	waited := gracefulStopAt.Sub(shutdownStartedAt)
	if waited < 50*time.Millisecond || waited > 220*time.Millisecond {
		t.Fatalf("remaining drain wait = %v, want ~100ms (within 50ms..220ms)", waited)
	}
}

func TestShutdownTimeoutForcesStopEvenDuringDrainDelay(t *testing.T) {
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
	srv := NewServer(
		&config.ServerConfig{},
		shutdownRegistry{close: func() error { return nil }},
		WithServerShutdownDrainDelay(2*time.Second),
		WithServerGrpcServerOption(grpc.ChainUnaryInterceptor(hold)),
	)
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- srv.(*server).ServeListener(lis) }()
	t.Cleanup(func() {
		select {
		case <-release:
		default:
			close(release)
		}
		<-serving
	})

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	rpcDone := make(chan error, 1)
	go func() {
		_, err := grpc_health_v1.NewHealthClient(conn).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
		rpcDone <- err
	}()
	awaitShutdownTest(t, started)

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	start := time.Now()
	err = srv.Shutdown(ctx)
	elapsed := time.Since(start)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Shutdown() = %v, want context.DeadlineExceeded", err)
	}
	if elapsed > 500*time.Millisecond {
		t.Fatalf("Shutdown took %v, expected prompt forced stop after 80ms timeout", elapsed)
	}
	if rpcErr := awaitShutdownTest(t, rpcDone); rpcErr == nil {
		t.Fatal("in-flight RPC succeeded after forced stop")
	}
}

func TestDrainRejectsNilAndUnsupportedServer(t *testing.T) {
	if err := Drain(t.Context(), nil); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Drain(nil) = %v, want ErrUnsupported", err)
	}
	var typedNil *server
	if err := Drain(t.Context(), typedNil); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Drain(typedNil) = %v, want ErrUnsupported", err)
	}
	if err := Drain(t.Context(), struct{}{}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Drain(unsupported) = %v, want ErrUnsupported", err)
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
