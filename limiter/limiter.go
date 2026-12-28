package limiter

import (
	"context"
	"strings"

	"golang.org/x/time/rate"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const healthServicePrefix = "/grpc.health.v1.Health/"

// RateLimiter 限流器接口
type RateLimiter interface {
	Allow() bool
	Wait(ctx context.Context) error
}

// TokenBucketLimiter 令牌桶限流器
type TokenBucketLimiter struct {
	limiter *rate.Limiter
}

// NewTokenBucketLimiter 创建新的令牌桶限流器
// @params tokenRate 令牌产生速率（每秒产生的令牌数）
// @params bucketSize 令牌桶容量（最大可存储的令牌数）
func NewTokenBucketLimiter(tokenRate float64, bucketSize int) *TokenBucketLimiter {
	// 确保最小速率不小于每秒1个请求，桶容量至少为1避免拒绝所有请求
	if tokenRate < 1 {
		tokenRate = 1
	}
	if bucketSize < 1 {
		bucketSize = 1
	}
	return &TokenBucketLimiter{
		limiter: rate.NewLimiter(rate.Limit(tokenRate), bucketSize),
	}
}

func (l *TokenBucketLimiter) Allow() bool {
	return l.limiter.Allow()
}

func (l *TokenBucketLimiter) Wait(ctx context.Context) error {
	return l.limiter.Wait(ctx)
}

func isHealthMethod(fullMethod string) bool {
	return strings.HasPrefix(fullMethod, healthServicePrefix)
}

// RateLimitInterceptor 创建一元 RPC 限流拦截器（自动放行标准健康检查）。
func RateLimitInterceptor(limiter RateLimiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if (info == nil || !isHealthMethod(info.FullMethod)) && !limiter.Allow() {
			return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(ctx, req)
	}
}

// StreamRateLimitInterceptor 创建流式 RPC 限流拦截器（自动放行标准健康检查）。
func StreamRateLimitInterceptor(limiter RateLimiter) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if (info == nil || !isHealthMethod(info.FullMethod)) && !limiter.Allow() {
			return status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(srv, ss)
	}
}
