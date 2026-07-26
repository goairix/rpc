package middleware

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/status"

	rpcError "github.com/dysodeng/rpc/errors"
)

func Logging(log *zap.Logger) UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		startTime := time.Now()

		resp, err := handler(ctx, req)

		logRpcResult(log, info.FullMethod, startTime, err)

		return resp, err
	}
}

// StreamLogging 流式请求日志中间件
func StreamLogging(log *zap.Logger) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		startTime := time.Now()

		err := handler(srv, ss)

		logRpcResult(log, info.FullMethod, startTime, err)

		return err
	}
}

func logRpcResult(log *zap.Logger, method string, startTime time.Time, err error) {
	if log == nil {
		return
	}
	if err == nil {
		entry := log.Check(zap.DebugLevel, "rpc request completed")
		if entry == nil {
			return
		}
		entry.Write(
			zap.String("method", method),
			zap.Float64(
				"latency_ms",
				float64(time.Since(startTime).Nanoseconds())/1e6,
			),
			zap.String("status_code", "OK"),
		)
		return
	}

	st, _ := status.FromError(err)
	fields := []zap.Field{
		zap.String("method", method),
		zap.Float64("latency_ms", float64(time.Since(startTime).Nanoseconds())/1e6),
		zap.String("status_code", st.Code().String()),
		zap.Error(err),
	}

	// 转换为 rpc 错误并判断是否为业务错误
	rpcErr := rpcError.ToError(err)
	var e *rpcError.Error
	if errors.As(rpcErr, &e) && e.Code >= 11000 && e.Code < 20000 {
		// 业务错误使用 Info 级别记录
		log.Info("rpc business error", fields...)
	} else {
		log.Error("rpc request failed", fields...)
	}
}
