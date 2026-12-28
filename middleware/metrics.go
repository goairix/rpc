package middleware

import (
	"context"
	"time"

	rpcError "github.com/goairix/rpc/errors"
	"github.com/goairix/rpc/metrics"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func metricStatusLabel(err error) string {
	if err == nil {
		return codes.OK.String()
	}
	if rpcError.IsBusinessError(err) {
		return "BUSINESS_ERROR"
	}
	code := status.Code(err)
	if code <= codes.Unauthenticated {
		return code.String()
	}
	return "CUSTOM_ERROR"
}

func Metrics(rec *metrics.Recorder) UnaryServerInterceptor {
	if rec == nil {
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
		rec.RecordServerRequest(
			ctx,
			method,
			metricStatusLabel(err),
			time.Since(startTime).Seconds(),
		)
		return resp, err
	}
}

// StreamMetrics 流式请求指标中间件。
func StreamMetrics(rec *metrics.Recorder) grpc.StreamServerInterceptor {
	if rec == nil {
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
		rec.RecordServerRequest(
			ctx,
			method,
			metricStatusLabel(err),
			time.Since(startTime).Seconds(),
		)
		return err
	}
}
