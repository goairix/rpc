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

func (*rejectingLimiter) Allow() bool {
	return false
}

func (l *rejectingLimiter) Wait(context.Context) error {
	l.waitCalled = true
	return nil
}

func TestRateLimitInterceptorRejectsWithoutWaiting(t *testing.T) {
	limiter := &rejectingLimiter{}
	handlerCalled := false
	_, err := RateLimitInterceptor(limiter)(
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
	if limiter.waitCalled {
		t.Fatal("rate limiter waited instead of rejecting immediately")
	}
}

func TestNewTokenBucketLimiterPreservesFractionalRate(t *testing.T) {
	limiter := NewTokenBucketLimiter(1.5, 1)
	if got := float64(limiter.limiter.Limit()); got != 1.5 {
		t.Fatalf("configured rate = %v, want 1.5", got)
	}
}

func TestNewTokenBucketLimiterClampsNonPositiveBucketSize(t *testing.T) {
	l := NewTokenBucketLimiter(10, 0)
	if !l.Allow() {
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
