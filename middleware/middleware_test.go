package middleware

import (
	"context"
	stderrors "errors"
	"reflect"
	"sync"
	"testing"

	rpcError "github.com/goairix/rpc/errors"
	"github.com/goairix/rpc/logger"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestUnaryChainPreservesOrderAndSupportsRepeatedNextCalls(t *testing.T) {
	var calls []string
	first := func(
		ctx context.Context,
		req interface{},
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		calls = append(calls, "first-before")
		if _, err := handler(ctx, req); err != nil {
			return nil, err
		}
		calls = append(calls, "first-between")
		response, err := handler(ctx, req)
		calls = append(calls, "first-after")
		return response, err
	}
	second := func(
		ctx context.Context,
		req interface{},
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		calls = append(calls, "second-before")
		response, err := handler(ctx, req)
		calls = append(calls, "second-after")
		return response, err
	}
	chain := Chain(first, second)
	_, err := chain(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{},
		func(context.Context, interface{}) (interface{}, error) {
			calls = append(calls, "handler")
			return nil, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	want := []string{
		"first-before",
		"second-before",
		"handler",
		"second-after",
		"first-between",
		"second-before",
		"handler",
		"second-after",
		"first-after",
	}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("calls = %v, want %v", calls, want)
	}
}

func TestUnaryChainIsSafeForParallelRequests(t *testing.T) {
	chain := Chain(func(
		ctx context.Context,
		req interface{},
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		return handler(ctx, req)
	})
	const requests = 100
	var wg sync.WaitGroup
	wg.Add(requests)
	for range requests {
		go func() {
			defer wg.Done()
			response, err := chain(
				context.Background(),
				"request",
				&grpc.UnaryServerInfo{},
				func(
					_ context.Context,
					req interface{},
				) (interface{}, error) {
					return req, nil
				},
			)
			if err != nil {
				t.Errorf("chain error = %v", err)
				return
			}
			if response != "request" {
				t.Errorf("response = %v, want request", response)
			}
		}()
	}
	wg.Wait()
}

func BenchmarkUnaryChain(b *testing.B) {
	interceptor := func(
		ctx context.Context,
		req interface{},
		_ *grpc.UnaryServerInfo,
		handler grpc.UnaryHandler,
	) (interface{}, error) {
		return handler(ctx, req)
	}
	chain := Chain(interceptor, interceptor, interceptor, interceptor)
	info := &grpc.UnaryServerInfo{FullMethod: "/bench.Call"}
	handler := func(context.Context, interface{}) (interface{}, error) {
		return nil, nil
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if _, err := chain(ctx, nil, info, handler); err != nil {
			b.Fatal(err)
		}
	}
}

func TestRecoverySafeWhenLoggerNotInitialized(t *testing.T) {
	prev := logger.Logger()
	logger.SetLogger(nil)
	t.Cleanup(func() { logger.SetLogger(prev) })

	_, err := Recovery()(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/test.Svc/Panic"},
		func(context.Context, interface{}) (interface{}, error) {
			panic("boom")
		},
	)
	if status.Code(err) != codes.Internal {
		t.Fatalf("unary recovery code = %s, want Internal", status.Code(err))
	}

	streamErr := StreamRecovery()(
		nil,
		nil,
		&grpc.StreamServerInfo{FullMethod: "/test.Svc/StreamPanic"},
		func(interface{}, grpc.ServerStream) error {
			panic("stream boom")
		},
	)
	if status.Code(streamErr) != codes.Internal {
		t.Fatalf("stream recovery code = %s, want Internal", status.Code(streamErr))
	}
}

func TestStreamChainOrderAndParallelSafety(t *testing.T) {
	var calls []string
	first := func(srv interface{}, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		calls = append(calls, "first-before")
		err := handler(srv, ss)
		calls = append(calls, "first-after")
		return err
	}
	second := func(srv interface{}, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		calls = append(calls, "second-before")
		err := handler(srv, ss)
		calls = append(calls, "second-after")
		return err
	}
	chain := StreamChain(first, second)
	if err := chain(nil, nil, &grpc.StreamServerInfo{}, func(interface{}, grpc.ServerStream) error {
		calls = append(calls, "handler")
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	want := []string{"first-before", "second-before", "handler", "second-after", "first-after"}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("stream calls = %v, want %v", calls, want)
	}

	parallelChain := StreamChain(func(srv interface{}, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		return handler(srv, ss)
	})
	var wg sync.WaitGroup
	for range 64 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := parallelChain(nil, nil, &grpc.StreamServerInfo{}, func(interface{}, grpc.ServerStream) error {
				return nil
			}); err != nil {
				t.Errorf("parallel stream chain error = %v", err)
			}
		}()
	}
	wg.Wait()
}

func TestMetricStatusLabelNormalizesCustomCodes(t *testing.T) {
	if got := metricStatusLabel(nil); got != "OK" {
		t.Fatalf("nil label = %q, want OK", got)
	}
	if got := metricStatusLabel(rpcError.New(11001, "biz")); got != "BUSINESS_ERROR" {
		t.Fatalf("business error label = %q, want BUSINESS_ERROR", got)
	}
	if got := metricStatusLabel(status.Error(codes.Code(11002), "biz")); got != "BUSINESS_ERROR" {
		t.Fatalf("grpc business error label = %q, want BUSINESS_ERROR", got)
	}
	if got := metricStatusLabel(status.Error(codes.Unavailable, "down")); got != "Unavailable" {
		t.Fatalf("standard error label = %q, want Unavailable", got)
	}
	if got := metricStatusLabel(status.Error(codes.Code(10001), "sys")); got != "CUSTOM_ERROR" {
		t.Fatalf("custom system error label = %q, want CUSTOM_ERROR", got)
	}
	if got := metricStatusLabel(stderrors.New("plain")); got != "Unknown" {
		t.Fatalf("plain error label = %q, want Unknown", got)
	}
}

func BenchmarkStreamChain(b *testing.B) {
	interceptor := func(
		srv interface{},
		ss grpc.ServerStream,
		_ *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		return handler(srv, ss)
	}
	chain := StreamChain(interceptor, interceptor, interceptor, interceptor)
	info := &grpc.StreamServerInfo{FullMethod: "/bench.Stream"}
	handler := func(interface{}, grpc.ServerStream) error { return nil }

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if err := chain(nil, nil, info, handler); err != nil {
			b.Fatal(err)
		}
	}
}
