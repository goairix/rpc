package limiter

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type rejectingLimiter struct {
	waitCalled bool
}

func (*rejectingLimiter) Allow() bool                  { return false }
func (l *rejectingLimiter) Wait(context.Context) error { l.waitCalled = true; return nil }

type allowingLimiter struct{}

func (*allowingLimiter) Allow() bool                { return true }
func (*allowingLimiter) Wait(context.Context) error { return nil }

func TestRateLimitInterceptorRejectsWithoutWaiting(t *testing.T) {
	lim := &rejectingLimiter{}
	handlerCalled := false
	_, err := RateLimitInterceptor(lim)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{},
		func(context.Context, interface{}) (interface{}, error) {
			handlerCalled = true
			return nil, nil
		},
	)

	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("status code = %s, want %s", status.Code(err), codes.ResourceExhausted)
	}
	if handlerCalled {
		t.Fatal("rate-limited request reached handler")
	}
	if lim.waitCalled {
		t.Fatal("rate limiter waited instead of rejecting immediately")
	}
}

func TestNewTokenBucketLimiterBounds(t *testing.T) {
	lim := NewTokenBucketLimiter(1.5, 1)
	if got := float64(lim.limiter.Limit()); got != 1.5 {
		t.Fatalf("configured rate = %v, want 1.5", got)
	}
	if !NewTokenBucketLimiter(10, 0).Allow() {
		t.Fatal("limiter with clamped bucketSize rejected first request")
	}
}

func TestRateLimitInterceptorsBypassHealthChecks(t *testing.T) {
	lim := &rejectingLimiter{}
	called := false
	_, err := RateLimitInterceptor(lim)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"},
		func(context.Context, interface{}) (interface{}, error) {
			called = true
			return "ok", nil
		},
	)
	if err != nil || !called {
		t.Fatalf("unary health check blocked: err=%v called=%v", err, called)
	}

	streamCalled := false
	err = StreamRateLimitInterceptor(lim)(
		nil,
		nil,
		&grpc.StreamServerInfo{FullMethod: "/grpc.health.v1.Health/Watch"},
		func(interface{}, grpc.ServerStream) error {
			streamCalled = true
			return nil
		},
	)
	if err != nil || !streamCalled {
		t.Fatalf("stream health check blocked: err=%v called=%v", err, streamCalled)
	}

	err = StreamRateLimitInterceptor(lim)(
		nil,
		nil,
		&grpc.StreamServerInfo{FullMethod: "/app.Service/Stream"},
		func(interface{}, grpc.ServerStream) error {
			t.Fatal("rate-limited stream reached handler")
			return nil
		},
	)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("stream status code = %s, want %s", status.Code(err), codes.ResourceExhausted)
	}
}

func TestMethodLimiterIsolatesMethodsAndBypassesHealth(t *testing.T) {
	ml := NewMethodLimiter(&allowingLimiter{}, map[string]RateLimiter{
		"/order.Svc/Create": &rejectingLimiter{},
	})

	_, err := MethodRateLimitInterceptor(ml)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/order.Svc/Create"},
		func(context.Context, interface{}) (interface{}, error) { return nil, nil },
	)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("Create code = %v, want ResourceExhausted", status.Code(err))
	}

	_, err = MethodRateLimitInterceptor(ml)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/order.Svc/Get"},
		func(context.Context, interface{}) (interface{}, error) { return "ok", nil },
	)
	if err != nil {
		t.Fatalf("Get err = %v, want nil", err)
	}

	// Stream health bypass
	err = StreamMethodRateLimitInterceptor(NewMethodLimiter(&rejectingLimiter{}, nil))(
		nil,
		nil,
		&grpc.StreamServerInfo{FullMethod: "/grpc.health.v1.Health/Watch"},
		func(interface{}, grpc.ServerStream) error { return nil },
	)
	if err != nil {
		t.Fatalf("health watch err = %v", err)
	}
}

func TestConcurrencyLimiterCapsInFlightAndReleases(t *testing.T) {
	cl := NewConcurrencyLimiter(1)
	started := make(chan struct{})
	release := make(chan struct{})
	done := make(chan error, 1)

	go func() {
		_, err := ConcurrencyLimitInterceptor(cl)(
			context.Background(),
			nil,
			&grpc.UnaryServerInfo{FullMethod: "/svc/Slow"},
			func(context.Context, interface{}) (interface{}, error) {
				close(started)
				<-release
				return nil, nil
			},
		)
		done <- err
	}()
	<-started

	// 第二次并发请求应被立即拒绝
	_, err := ConcurrencyLimitInterceptor(cl)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/svc/Slow"},
		func(context.Context, interface{}) (interface{}, error) {
			t.Fatal("over-limit request reached handler")
			return nil, nil
		},
	)
	if status.Code(err) != codes.ResourceExhausted {
		t.Fatalf("over-limit code = %v, want ResourceExhausted", status.Code(err))
	}

	// 健康检查在满载时仍放行
	_, err = ConcurrencyLimitInterceptor(cl)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/grpc.health.v1.Health/Check"},
		func(context.Context, interface{}) (interface{}, error) { return "ok", nil },
	)
	if err != nil {
		t.Fatalf("health check rejected under full concurrency: %v", err)
	}

	close(release)
	if err := <-done; err != nil {
		t.Fatalf("first request err = %v", err)
	}
	if cl.InFlight() != 0 {
		t.Fatalf("inFlight = %d, want 0", cl.InFlight())
	}
}
