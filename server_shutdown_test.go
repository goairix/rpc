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
	"github.com/goairix/rpc/naming"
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
	go func() { stopped <- Shutdown(t.Context(), srv) }()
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
	err := Shutdown(ctx, srv)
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
	go func() { done <- Shutdown(ctx, srv) }()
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

func TestShutdownReportsUnsupportedServer(t *testing.T) {
	type legacyServer struct{ Server }
	if err := Shutdown(t.Context(), legacyServer{}); !errors.Is(err, errors.ErrUnsupported) {
		t.Fatalf("Shutdown() = %v, want unsupported", err)
	}
}
