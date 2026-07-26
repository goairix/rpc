package retry

import (
	"context"
	"errors"
	"testing"
	"time"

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
		func(
			context.Context,
			string,
			interface{},
			interface{},
			*grpc.ClientConn,
			...grpc.CallOption,
		) error {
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
		func(
			context.Context,
			string,
			interface{},
			interface{},
			*grpc.ClientConn,
			...grpc.CallOption,
		) error {
			return status.Error(codes.Unavailable, "unavailable")
		},
	)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("interceptor error = %v, want context canceled", err)
	}
}
