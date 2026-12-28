package breaker

import (
	"context"
	"errors"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrCircuitOpen 熔断器打开时返回的标准错误。
var ErrCircuitOpen = status.Error(codes.Unavailable, "circuit breaker is open")

var errCircuitOpen = ErrCircuitOpen

// IsCircuitOpen 判断错误是否为熔断器拒绝错误。
func IsCircuitOpen(err error) bool {
	return errors.Is(err, ErrCircuitOpen)
}

// Interceptor 熔断器拦截器
func Interceptor(cb CircuitBreaker) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if cb == nil {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
		return cb.Execute(
			ctx,
			func() error {
				// 执行正常的 RPC 调用
				return invoker(ctx, method, req, reply, cc, opts...)
			},
			func(err error) error {
				if err == nil {
					return ErrCircuitOpen
				}
				return err
			},
		)
	}
}
