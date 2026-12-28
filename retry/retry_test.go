package retry

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/goairix/rpc/breaker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInterceptorAttemptsOnceWhenMaxAttemptsIsZero(t *testing.T) {
	policy := &Policy{
		MaxAttempts:       0,
		InitialBackoff:    time.Millisecond,
		MaxBackoff:        time.Millisecond,
		BackoffMultiplier: 1,
		RetryableErrors:   []codes.Code{codes.Unavailable},
	}
	invocations := 0
	wantErr := errors.New("failed")
	err := Interceptor(policy)(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			invocations++
			return wantErr
		},
	)

	if !errors.Is(err, wantErr) {
		t.Fatalf("interceptor error = %v, want %v", err, wantErr)
	}
	if invocations != 1 {
		t.Fatalf("invocations = %d, want 1", invocations)
	}
}

func TestInterceptorStopsBackoffWhenContextIsCanceled(t *testing.T) {
	policy := &Policy{
		MaxAttempts:       3,
		InitialBackoff:    time.Hour,
		MaxBackoff:        time.Hour,
		BackoffMultiplier: 1,
		RetryableErrors:   []codes.Code{codes.Unavailable},
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	err := Interceptor(policy)(
		ctx,
		"/users.Get",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			return status.Error(codes.Unavailable, "unavailable")
		},
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interceptor error = %v, want context canceled", err)
	}
}

func TestInterceptorNilPolicyAndNonPositiveParams(t *testing.T) {
	calls := 0
	err := Interceptor(nil)(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			calls++
			return nil
		},
	)
	if err != nil || calls != 1 {
		t.Fatalf("nil policy call err=%v calls=%d", err, calls)
	}

	calls = 0
	policy := &Policy{
		MaxAttempts:       3,
		InitialBackoff:    -time.Second,
		MaxBackoff:        -time.Second,
		BackoffMultiplier: -2,
		RetryableErrors:   []codes.Code{codes.Unavailable},
	}
	err = Interceptor(policy)(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			calls++
			if calls == 3 {
				return nil
			}
			return status.Error(codes.Unavailable, "retry me")
		},
	)
	if err != nil || calls != 3 {
		t.Fatalf("non-positive params retry err=%v calls=%d", err, calls)
	}
}

func TestInterceptorSkipsCircuitOpenError(t *testing.T) {
	calls := 0
	policy := &Policy{
		MaxAttempts:     5,
		InitialBackoff:  time.Millisecond,
		RetryableErrors: []codes.Code{codes.Unavailable},
	}
	err := Interceptor(policy)(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			calls++
			return breaker.ErrCircuitOpen
		},
	)
	if !breaker.IsCircuitOpen(err) {
		t.Fatalf("err = %v, want ErrCircuitOpen", err)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1", calls)
	}
}

func TestRetryBudgetStopsStormOnSustainedFailures(t *testing.T) {
	budget := NewBudget(time.Second, 2, 0.1)
	policy := &Policy{
		MaxAttempts:     5,
		InitialBackoff:  time.Millisecond,
		DisableJitter:   true,
		RetryableErrors: []codes.Code{codes.Unavailable},
		Budget:          budget,
	}
	invocations := 0
	for range 5 {
		_ = Interceptor(policy)(
			context.Background(),
			"/svc/Op",
			nil,
			nil,
			nil,
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				invocations++
				return status.Error(codes.Unavailable, "down")
			},
		)
	}
	// 5 次首次调用 + 预算内最多 ~2-3 次重试，远低于无预算的 25 次
	if invocations > 8 {
		t.Fatalf("invocations = %d, expected retry budget to cap retries <= 8", invocations)
	}
}

func TestShouldRetryPredicateControlsPerMethodRetry(t *testing.T) {
	policy := &Policy{
		MaxAttempts:    3,
		InitialBackoff: time.Millisecond,
		DisableJitter:  true,
		ShouldRetry: func(method string, err error) bool {
			return strings.HasSuffix(method, "/Get") && status.Code(err) == codes.Unavailable
		},
	}
	writeCalls := 0
	_ = Interceptor(policy)(
		context.Background(),
		"/order.Svc/Create",
		nil,
		nil,
		nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			writeCalls++
			return status.Error(codes.Unavailable, "down")
		},
	)
	if writeCalls != 1 {
		t.Fatalf("non-idempotent write calls = %d, want 1", writeCalls)
	}

	readCalls := 0
	_ = Interceptor(policy)(
		context.Background(),
		"/order.Svc/Get",
		nil,
		nil,
		nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			readCalls++
			return status.Error(codes.Unavailable, "down")
		},
	)
	if readCalls != 3 {
		t.Fatalf("idempotent read calls = %d, want 3", readCalls)
	}
}

func TestApplyJitterWithinBounds(t *testing.T) {
	base := 100 * time.Millisecond
	minWant := 80 * time.Millisecond
	maxWant := 120 * time.Millisecond
	seenDistinct := false
	first := applyJitter(base, 0.2)
	for range 100 {
		got := applyJitter(base, 0.2)
		if got < minWant || got > maxWant {
			t.Fatalf("jittered backoff %v outside [%v, %v]", got, minWant, maxWant)
		}
		if got != first {
			seenDistinct = true
		}
	}
	if !seenDistinct {
		t.Fatal("applyJitter produced identical values across 100 samples")
	}
}

func TestInterceptorDoesNotRetryPlainNonGRPCError(t *testing.T) {
	calls := 0
	plainErr := errors.New("marshal failure")
	policy := &Policy{
		MaxAttempts:     5,
		InitialBackoff:  time.Millisecond,
		RetryableErrors: []codes.Code{codes.Unavailable},
	}
	err := Interceptor(policy)(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
			calls++
			return plainErr
		},
	)
	if !errors.Is(err, plainErr) {
		t.Fatalf("err = %v, want %v", err, plainErr)
	}
	if calls != 1 {
		t.Fatalf("calls = %d, want 1 (plain non-gRPC errors must not be retried)", calls)
	}
}
