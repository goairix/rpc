package middleware

import (
	"context"
	"log/slog"
	"time"

	rpcError "github.com/goairix/rpc/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"
)

func Logging(log *slog.Logger) UnaryServerInterceptor {
	if log == nil {
		return func(ctx context.Context, req interface{}, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
			return handler(ctx, req)
		}
	}
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		startTime := time.Now()
		resp, err := handler(ctx, req)
		method := ""
		if info != nil {
			method = info.FullMethod
		}
		logRPCResult(ctx, log, "server", method, startTime, err)
		return resp, err
	}
}

// StreamLogging 流式请求日志中间件。
func StreamLogging(log *slog.Logger) grpc.StreamServerInterceptor {
	if log == nil {
		return func(srv interface{}, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
			return handler(srv, ss)
		}
	}
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		startTime := time.Now()
		err := handler(srv, ss)
		ctx := context.Background()
		if ss != nil {
			ctx = ss.Context()
		}
		method := ""
		if info != nil {
			method = info.FullMethod
		}
		logRPCResult(ctx, log, "server", method, startTime, err)
		return err
	}
}

func logRPCResult(ctx context.Context, log *slog.Logger, role, method string, startTime time.Time, err error) {
	if log == nil {
		return
	}
	if err == nil {
		if !log.Enabled(ctx, slog.LevelDebug) {
			return
		}
		attrs := appendTraceAttrs(ctx, []slog.Attr{
			slog.String("role", role),
			slog.String("method", method),
			slog.Float64("latency_ms", float64(time.Since(startTime).Nanoseconds())/1e6),
			slog.String("status_code", "OK"),
		})
		log.LogAttrs(ctx, slog.LevelDebug, "rpc request completed", attrs...)
		return
	}

	isBiz := rpcError.IsBusinessError(err)
	level := slog.LevelError
	msg := "rpc request failed"
	if isBiz {
		level = slog.LevelInfo
		msg = "rpc business error"
	}
	if !log.Enabled(ctx, level) {
		return
	}

	st, _ := status.FromError(err)
	attrs := appendTraceAttrs(ctx, []slog.Attr{
		slog.String("role", role),
		slog.String("method", method),
		slog.Float64("latency_ms", float64(time.Since(startTime).Nanoseconds())/1e6),
		slog.String("status_code", st.Code().String()),
		slog.String("error", err.Error()),
	})
	log.LogAttrs(ctx, level, msg, attrs...)
}
