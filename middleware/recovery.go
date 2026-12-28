package middleware

import (
	"context"
	"log/slog"
	"runtime/debug"

	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Recovery(log *slog.Logger) UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp interface{}, err error) {
		defer func() {
			if r := recover(); r != nil {
				if log != nil {
					method := ""
					if info != nil {
						method = info.FullMethod
					}
					attrs := appendTraceAttrs(ctx, []slog.Attr{
						slog.String("method", method),
						slog.Any("panic", r),
						slog.String("stack", string(debug.Stack())),
					})
					log.LogAttrs(ctx, slog.LevelError, "rpc panic recovered", attrs...)
				}
				err = status.Error(codes.Internal, "Internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// StreamRecovery 流式请求 panic 恢复中间件。
func StreamRecovery(log *slog.Logger) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				if log != nil {
					ctx := context.Background()
					if ss != nil {
						ctx = ss.Context()
					}
					method := ""
					if info != nil {
						method = info.FullMethod
					}
					attrs := appendTraceAttrs(ctx, []slog.Attr{
						slog.String("method", method),
						slog.Any("panic", r),
						slog.String("stack", string(debug.Stack())),
					})
					log.LogAttrs(ctx, slog.LevelError, "rpc stream panic recovered", attrs...)
				}
				err = status.Error(codes.Internal, "Internal server error")
			}
		}()
		return handler(srv, ss)
	}
}

func appendTraceAttrs(ctx context.Context, attrs []slog.Attr) []slog.Attr {
	if ctx == nil {
		return attrs
	}
	sc := trace.SpanContextFromContext(ctx)
	if sc.IsValid() {
		attrs = append(attrs,
			slog.String("trace_id", sc.TraceID().String()),
			slog.String("span_id", sc.SpanID().String()),
		)
	}
	return attrs
}
