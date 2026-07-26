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
