package breaker

import (
	"context"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var errCircuitOpen = status.Error(codes.Unavailable, "circuit breaker is open")

// Interceptor 熔断器拦截器
func Interceptor(cb CircuitBreaker) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		return cb.Execute(
			ctx,
			func() error {
				// 执行正常的 RPC 调用
				return invoker(ctx, method, req, reply, cc, opts...)
			},
			func(err error) error {
				if err == nil {
					return errCircuitOpen
				}
				return err
			},
		)
	}
}
