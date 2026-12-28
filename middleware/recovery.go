package middleware

import (
	"context"
	"runtime/debug"

	"github.com/goairix/rpc/logger"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func Recovery() UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (resp any, err error) {
		defer func() {
			if r := recover(); r != nil {
				if log := logger.Logger(); log != nil {
					log.Error("panic recovered",
						zap.Any("panic", r),
						zap.String("stack", string(debug.Stack())),
					)
				}
				err = status.Error(codes.Internal, "Internal server error")
			}
		}()
		return handler(ctx, req)
	}
}

// StreamRecovery 流式请求panic恢复中间件
func StreamRecovery() grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) (err error) {
		defer func() {
			if r := recover(); r != nil {
				if log := logger.Logger(); log != nil {
					log.Error("stream panic recovered",
						zap.Any("panic", r),
						zap.String("stack", string(debug.Stack())),
					)
				}
				err = status.Error(codes.Internal, "Internal server error")
			}
		}()
		return handler(srv, ss)
	}
}
