package rpc

import (
	"context"
	"errors"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/goairix/rpc/naming"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health/grpc_health_v1"
	gt "google.golang.org/grpc/interop/grpc_testing"
)

type fakeRegistration struct {
	inst       naming.Instance
	deregister func(context.Context) error
}

func (r *fakeRegistration) Instance() naming.Instance                         { return r.inst.Clone() }
func (r *fakeRegistration) Update(_ context.Context, _ naming.Instance) error { return nil }
func (r *fakeRegistration) Deregister(ctx context.Context) error {
	if r.deregister != nil {
		return r.deregister(ctx)
	}
	return nil
}

type fakeRegistrar struct {
	mu           sync.Mutex
	registered   []naming.Instance
	deregistered []string
	registerFn   func(context.Context, naming.Instance) error
	deregister   func(context.Context) error
	closeFn      func() error
	registerCh   chan naming.Instance
}

func (r *fakeRegistrar) Register(ctx context.Context, inst naming.Instance, _ ...naming.RegisterOption) (naming.Registration, error) {
	r.mu.Lock()
	fn := r.registerFn
	r.mu.Unlock()
	if fn != nil {
		if err := fn(ctx, inst.Clone()); err != nil {
			return nil, err
		}
	}
	r.mu.Lock()
	r.registered = append(r.registered, inst.Clone())
	ch := r.registerCh
	r.mu.Unlock()
	if ch != nil {
		select {
		case ch <- inst.Clone():
		default:
		}
	}
	return &fakeRegistration{
		inst: inst,
		deregister: func(dctx context.Context) error {
			r.mu.Lock()
			r.deregistered = append(r.deregistered, inst.ServiceName)
			deregFn := r.deregister
			r.mu.Unlock()
			if deregFn != nil {
				return deregFn(dctx)
			}
			return nil
		},
	}, nil
}

func (r *fakeRegistrar) Close() error {
	if r.closeFn != nil {
		return r.closeFn()
	}
	return nil
}

type testService struct {
	gt.UnimplementedTestServiceServer
}

func (*testService) EmptyCall(context.Context, *gt.Empty) (*gt.Empty, error) { return &gt.Empty{}, nil }

func awaitTest[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case v := <-ch:
		return v
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting in server test")
		var zero T
		return zero
	}
}

func TestServerDeferredRegistrationOnDynamicPortAndGracefulShutdown(t *testing.T) {
	regCh := make(chan naming.Instance, 1)
	deregCalled := make(chan struct{})
	reg := &fakeRegistrar{
		registerCh: regCh,
		deregister: func(context.Context) error {
			close(deregCalled)
			return nil
		},
	}

	customCalled := false
	customUnary := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		customCalled = true
		return handler(ctx, req)
	}

	srv, err := NewServer(
		WithRegistry(reg),
		WithSanitizeErrors(true),
		WithServerLimits(1<<20, 1<<20, 64),
		WithMaxInFlight(16),
		WithShutdownDrainDelay(20*time.Millisecond),
		WithGRPCOptions(grpc.UnaryInterceptor(customUnary)),
	)
	if err != nil {
		t.Fatal(err)
	}

	if err := RegisterService[gt.TestServiceServer](
		srv,
		gt.RegisterTestServiceServer,
		&testService{},
		WithServiceName("demo.TestService"),
		WithServiceVersion("v1.0.0"),
		WithServiceWeight(80),
	); err != nil {
		t.Fatal(err)
	}

	// 启动监听前不得提前发布注册信息（消除启动竞态）
	reg.mu.Lock()
	beforeCount := len(reg.registered)
	reg.mu.Unlock()
	if beforeCount != 0 {
		t.Fatalf("registered before ServeListener = %d, want 0", beforeCount)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- srv.ServeListener(lis) }()

	published := awaitTest(t, regCh)
	if published.Address != lis.Addr().String() || published.Weight != 80 || published.ServiceName != "demo.TestService" {
		t.Fatalf("published instance = %+v, want addr=%s", published, lis.Addr().String())
	}

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	if _, err := gt.NewTestServiceClient(conn).EmptyCall(ctx, &gt.Empty{}); err != nil {
		t.Fatal(err)
	}
	if !customCalled {
		t.Fatal("custom UnaryInterceptor was not invoked")
	}

	hc := grpc_health_v1.NewHealthClient(conn)
	resp, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "demo.TestService"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("health = %v, %v", resp, err)
	}

	if err := srv.Shutdown(ctx); err != nil {
		t.Fatal(err)
	}
	awaitTest(t, deregCalled)
	if err := awaitTest(t, serving); err != nil {
		t.Fatal(err)
	}

	postResp, err := srv.(*server).healthServer.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || postResp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("post-shutdown health = %v, %v; want NOT_SERVING", postResp, err)
	}
}

func TestShutdownDeadlineInterruptsActiveRPCAndPreservesDeregisterError(t *testing.T) {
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
	deregErr := errors.New("deregister failed")
	reg := &fakeRegistrar{
		deregister: func(context.Context) error { return deregErr },
	}
	srv, err := NewServer(WithRegistry(reg), WithGRPCOptions(grpc.ChainUnaryInterceptor(hold)))
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterService[gt.TestServiceServer](srv, gt.RegisterTestServiceServer, &testService{}, WithServiceName("demo.Svc")); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.ServeListener(lis) }()
	t.Cleanup(func() { srv.GRPCServer().Stop() })

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	rpcDone := make(chan error, 1)
	go func() {
		_, err := grpc_health_v1.NewHealthClient(conn).Check(t.Context(), &grpc_health_v1.HealthCheckRequest{})
		rpcDone <- err
	}()
	awaitTest(t, started)

	ctx, cancel := context.WithTimeout(t.Context(), 80*time.Millisecond)
	defer cancel()
	err = srv.Shutdown(ctx)
	if !errors.Is(err, context.DeadlineExceeded) || !errors.Is(err, deregErr) {
		t.Fatalf("Shutdown() = %v, want DeadlineExceeded + deregErr", err)
	}
	if err := awaitTest(t, rpcDone); err == nil {
		t.Fatal("in-flight RPC succeeded after forced stop")
	}
}

func TestNewServerRejectsNilTLS(t *testing.T) {
	if _, err := NewServer(WithServerTLS(nil)); !errors.Is(err, ErrNilTransportCredentials) {
		t.Fatalf("err = %v, want ErrNilTransportCredentials", err)
	}
}

func TestRegisterServiceValidatesNameBeforeBinding(t *testing.T) {
	srv, err := NewServer()
	if err != nil {
		t.Fatal(err)
	}
	bound := false
	err = RegisterService[gt.TestServiceServer](
		srv,
		func(r grpc.ServiceRegistrar, impl gt.TestServiceServer) {
			bound = true
			gt.RegisterTestServiceServer(r, impl)
		},
		&testService{},
		WithServiceName("bad/service"),
	)
	if !errors.Is(err, ErrInvalidServiceName) {
		t.Fatalf("err = %v, want ErrInvalidServiceName", err)
	}
	if bound {
		t.Fatal("registerFn was invoked despite invalid service name")
	}
}

func TestServerDrainKeepsServingAndDeductsShutdownDrainWindow(t *testing.T) {
	regCh := make(chan naming.Instance, 1)
	deregCount := 0
	var mu sync.Mutex
	reg := &fakeRegistrar{
		registerCh: regCh,
		deregister: func(context.Context) error {
			mu.Lock()
			deregCount++
			mu.Unlock()
			return nil
		},
	}

	srv, err := NewServer(
		WithRegistry(reg),
		WithShutdownDrainDelay(150*time.Millisecond),
	)
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterService[gt.TestServiceServer](srv, gt.RegisterTestServiceServer, &testService{}, WithServiceName("demo.DrainSvc")); err != nil {
		t.Fatal(err)
	}

	// 启动监听前健康状态不应提前置为 SERVING
	if _, err := srv.(*server).healthServer.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: "demo.DrainSvc"}); err == nil {
		t.Fatal("expected health check before ServeListener not to report SERVING")
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- srv.ServeListener(lis) }()
	awaitTest(t, regCh)

	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()

	// Drain 幂等触发摘流
	if err := srv.Drain(ctx); err != nil {
		t.Fatalf("first Drain() failed: %v", err)
	}
	if err := srv.Drain(ctx); err != nil {
		t.Fatalf("second Drain() failed: %v", err)
	}
	mu.Lock()
	gotDereg := deregCount
	mu.Unlock()
	if gotDereg != 1 {
		t.Fatalf("deregister count = %d, want 1", gotDereg)
	}

	// Drain 后健康状态必须为 NOT_SERVING，但业务 RPC 仍可正常完成
	hc := grpc_health_v1.NewHealthClient(conn)
	hResp, err := hc.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "demo.DrainSvc"})
	if err != nil || hResp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("health after Drain = %v, %v; want NOT_SERVING", hResp, err)
	}
	if _, err := gt.NewTestServiceClient(conn).EmptyCall(ctx, &gt.Empty{}); err != nil {
		t.Fatalf("RPC after Drain failed: %v", err)
	}

	// 等待超过 shutdownDrainDelay 后再调用 Shutdown，应直接进入 GracefulStop 而不重复等待 150ms
	time.Sleep(180 * time.Millisecond)
	start := time.Now()
	if err := srv.Shutdown(ctx); err != nil {
		t.Fatalf("Shutdown after Drain failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed >= 120*time.Millisecond {
		t.Fatalf("Shutdown after elapsed drain window took %v, expected immediate stop", elapsed)
	}
	if err := awaitTest(t, serving); err != nil {
		t.Fatalf("ServeListener returned %v", err)
	}
}

func TestShutdownWaitsForDeregisterBeforeDrainDelay(t *testing.T) {
	regCh := make(chan naming.Instance, 1)
	deregDelay := 80 * time.Millisecond
	drainDelay := 80 * time.Millisecond
	reg := &fakeRegistrar{
		registerCh: regCh,
		deregister: func(context.Context) error {
			time.Sleep(deregDelay)
			return nil
		},
	}

	srv, err := NewServer(WithRegistry(reg), WithShutdownDrainDelay(drainDelay))
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterService[gt.TestServiceServer](srv, gt.RegisterTestServiceServer, &testService{}, WithServiceName("demo.WaitOrder")); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- srv.ServeListener(lis) }()
	awaitTest(t, regCh)

	// 确认 gRPC 已开始 Serve 并处于 SERVING 后再测试 Shutdown 时序
	conn, err := grpc.NewClient("passthrough:///"+lis.Addr().String(), grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	hc := grpc_health_v1.NewHealthClient(conn)
	if resp, err := hc.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: "demo.WaitOrder"}); err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("pre-shutdown health = %v, %v", resp, err)
	}

	start := time.Now()
	if err := srv.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown failed: %v", err)
	}
	if elapsed := time.Since(start); elapsed < deregDelay+drainDelay-20*time.Millisecond {
		t.Fatalf("Shutdown elapsed = %v, want >= %v (deregister then drain delay)", elapsed, deregDelay+drainDelay)
	}
	if err := awaitTest(t, serving); err != nil {
		t.Fatalf("ServeListener returned %v", err)
	}
}

func TestServeListenerRollsBackPublishedServicesOnRegistrationError(t *testing.T) {
	regErr := errors.New("second service register failed")
	reg := &fakeRegistrar{
		registerFn: func(_ context.Context, inst naming.Instance) error {
			if inst.ServiceName == "demo.SvcB" {
				return regErr
			}
			return nil
		},
	}

	srv, err := NewServer(WithRegistry(reg))
	if err != nil {
		t.Fatal(err)
	}
	if err := RegisterService[gt.TestServiceServer](srv, gt.RegisterTestServiceServer, &testService{}, WithServiceName("demo.SvcA")); err != nil {
		t.Fatal(err)
	}
	if err := RegisterService[gt.TestServiceServer](srv, func(grpc.ServiceRegistrar, gt.TestServiceServer) {}, &testService{}, WithServiceName("demo.SvcB")); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	err = srv.ServeListener(lis)
	if !errors.Is(err, regErr) {
		t.Fatalf("ServeListener error = %v, want %v", err, regErr)
	}

	reg.mu.Lock()
	deregs := append([]string(nil), reg.deregistered...)
	reg.mu.Unlock()
	if len(deregs) != 1 || deregs[0] != "demo.SvcA" {
		t.Fatalf("deregistered = %v, want [demo.SvcA]", deregs)
	}

	resp, err := srv.(*server).healthServer.Check(t.Context(), &grpc_health_v1.HealthCheckRequest{Service: "demo.SvcA"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("demo.SvcA health after rollback = %v, %v; want NOT_SERVING", resp, err)
	}

	s := srv.(*server)
	s.mu.Lock()
	serving := s.serving
	pendingLen := len(s.pendingServices)
	s.mu.Unlock()
	if serving {
		t.Fatal("expected s.serving to be reset to false after failed publish")
	}
	if pendingLen != 2 {
		t.Fatalf("pendingServices len = %d, want 2 restored for retry", pendingLen)
	}
}

func TestRegisterServiceAfterDrainDoesNotBind(t *testing.T) {
	srv, err := NewServer()
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Drain(t.Context()); err != nil {
		t.Fatalf("Drain failed: %v", err)
	}

	bound := false
	err = RegisterService[gt.TestServiceServer](
		srv,
		func(r grpc.ServiceRegistrar, impl gt.TestServiceServer) {
			bound = true
			gt.RegisterTestServiceServer(r, impl)
		},
		&testService{},
		WithServiceName("demo.AfterDrain"),
	)
	if err == nil {
		t.Fatal("expected RegisterService after Drain to return error")
	}
	if bound {
		t.Fatal("registerFn was invoked even though server is draining")
	}
}

func TestPublishOneConcurrentDuplicateDeregistersExtraRegistration(t *testing.T) {
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	reg := &fakeRegistrar{
		registerFn: func(context.Context, naming.Instance) error {
			entered <- struct{}{}
			<-release
			return nil
		},
	}

	srv, err := NewServer(WithRegistry(reg))
	if err != nil {
		t.Fatal(err)
	}
	s := srv.(*server)

	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			errs <- s.publishOne(t.Context(), naming.Instance{ServiceName: "demo.Dup"}, "127.0.0.1:9000")
		}()
	}

	<-entered
	<-entered
	close(release)
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatalf("publishOne returned unexpected error: %v", err)
		}
	}

	reg.mu.Lock()
	regCount := len(reg.registered)
	deregCount := len(reg.deregistered)
	reg.mu.Unlock()
	if regCount != 2 {
		t.Fatalf("registered count = %d, want 2", regCount)
	}
	if deregCount != 1 {
		t.Fatalf("deregistered duplicate count = %d, want 1", deregCount)
	}
}

func TestServeListenerAbortsWhenDrainedRightBeforeServe(t *testing.T) {
	srv, err := NewServer()
	if err != nil {
		t.Fatal(err)
	}
	if err := srv.Drain(t.Context()); err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer lis.Close()

	if err := srv.ServeListener(lis); err == nil {
		t.Fatal("expected ServeListener on drained server to fail")
	}
}

func TestRegisterServiceAfterServeReturnsErrorWithoutFatal(t *testing.T) {
	srv, err := NewServer()
	if err != nil {
		t.Fatal(err)
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	serving := make(chan error, 1)
	go func() { serving <- srv.ServeListener(lis) }()
	defer func() {
		_ = srv.Shutdown(context.Background())
		<-serving
	}()

	// 等待进入 serving 状态
	deadline := time.Now().Add(2 * time.Second)
	s := srv.(*server)
	for time.Now().Before(deadline) {
		s.mu.Lock()
		started := s.serving
		s.mu.Unlock()
		if started {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}

	called := false
	err = RegisterService[gt.TestServiceServer](
		srv,
		func(grpc.ServiceRegistrar, gt.TestServiceServer) { called = true },
		&testService{},
		WithServiceName("demo.Late"),
	)
	if err == nil {
		t.Fatal("expected RegisterService after ServeListener to return error")
	}
	if called {
		t.Fatal("registerFn must not be invoked after ServeListener has started")
	}
}
