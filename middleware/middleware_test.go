package middleware

import (
	"context"
	"reflect"
	"sync"
	"testing"

	"google.golang.org/grpc"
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
