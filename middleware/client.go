package middleware

import (
	"context"
	"log/slog"
	"time"

	"github.com/goairix/rpc/metrics"
	"google.golang.org/grpc"
)

// ClientLogging 一元客户端调用日志中间件。
func ClientLogging(log *slog.Logger) grpc.UnaryClientInterceptor {
	if log == nil {
		return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
	}
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		startTime := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		logRPCResult(ctx, log, "client", method, startTime, err)
		return err
	}
}

// StreamClientLogging 流式客户端建流日志中间件。
func StreamClientLogging(log *slog.Logger) grpc.StreamClientInterceptor {
	if log == nil {
		return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(ctx, desc, cc, method, opts...)
		}
	}
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		startTime := time.Now()
		cs, err := streamer(ctx, desc, cc, method, opts...)
		logRPCResult(ctx, log, "client", method, startTime, err)
		return cs, err
	}
}

// ClientMetrics 一元客户端指标中间件。
func ClientMetrics(rec *metrics.Recorder) grpc.UnaryClientInterceptor {
	if rec == nil {
		return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
	}
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		startTime := time.Now()
		err := invoker(ctx, method, req, reply, cc, opts...)
		rec.RecordClientRequest(ctx, method, metricStatusLabel(err), time.Since(startTime).Seconds())
		return err
	}
}

// StreamClientMetrics 流式客户端指标中间件。
func StreamClientMetrics(rec *metrics.Recorder) grpc.StreamClientInterceptor {
	if rec == nil {
		return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(ctx, desc, cc, method, opts...)
		}
	}
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		startTime := time.Now()
		cs, err := streamer(ctx, desc, cc, method, opts...)
		rec.RecordClientRequest(ctx, method, metricStatusLabel(err), time.Since(startTime).Seconds())
		return cs, err
	}
}

// ClientTimeout 一元客户端默认超时中间件。
// 仅在调用方未设置 context deadline 时注入 defaultTimeout；不得用于长连接流式 RPC。
func ClientTimeout(defaultTimeout time.Duration) grpc.UnaryClientInterceptor {
	if defaultTimeout <= 0 {
		return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(ctx, method, req, reply, cc, opts...)
		}
	}
	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if _, hasDeadline := ctx.Deadline(); !hasDeadline {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, defaultTimeout)
			defer cancel()
		}
		return invoker(ctx, method, req, reply, cc, opts...)
	}
}
