package limiter

import (
	"context"
	"maps"
	"math"
	"strings"
	"sync/atomic"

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

// NewTokenBucketLimiter 创建新的令牌桶限流器。
// tokenRate 为每秒令牌产生速率（下限 1），bucketSize 为突发桶容量（下限 1）。
func NewTokenBucketLimiter(tokenRate float64, bucketSize int) *TokenBucketLimiter {
	if math.IsNaN(tokenRate) || math.IsInf(tokenRate, 0) || tokenRate < 1 {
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
	if l == nil || l.limiter == nil {
		return true
	}
	return l.limiter.Allow()
}

func (l *TokenBucketLimiter) Wait(ctx context.Context) error {
	if l == nil || l.limiter == nil {
		return nil
	}
	return l.limiter.Wait(ctx)
}

// MethodLimiter 支持按 gRPC FullMethod 独立限流，未配置的方法回退到默认限流器。
type MethodLimiter struct {
	defaultLimiter RateLimiter
	perMethod      map[string]RateLimiter
}

// NewMethodLimiter 创建按方法维度限流器。perMethod 会在构造时浅拷贝，之后只读无锁访问。
func NewMethodLimiter(defaultLimiter RateLimiter, perMethod map[string]RateLimiter) *MethodLimiter {
	var cloned map[string]RateLimiter
	if len(perMethod) > 0 {
		cloned = maps.Clone(perMethod)
	}
	return &MethodLimiter{
		defaultLimiter: defaultLimiter,
		perMethod:      cloned,
	}
}

// AllowMethod 判断指定方法本次请求是否放行。
func (m *MethodLimiter) AllowMethod(fullMethod string) bool {
	if m == nil {
		return true
	}
	if lim, ok := m.perMethod[fullMethod]; ok && lim != nil {
		return lim.Allow()
	}
	if m.defaultLimiter != nil {
		return m.defaultLimiter.Allow()
	}
	return true
}

// ConcurrencyLimiter 限制服务端最大同时在途请求数，防止慢请求堆积耗尽内存。
type ConcurrencyLimiter struct {
	maxInFlight int64
	inFlight    atomic.Int64
}

// NewConcurrencyLimiter 创建最大并发在途请求限流器（maxInFlight 下限为 1）。
func NewConcurrencyLimiter(maxInFlight int) *ConcurrencyLimiter {
	if maxInFlight < 1 {
		maxInFlight = 1
	}
	return &ConcurrencyLimiter{maxInFlight: int64(maxInFlight)}
}

// Acquire 尝试获取一个并发槽位；超出上限时立即返回 false。
func (c *ConcurrencyLimiter) Acquire() bool {
	if c == nil {
		return true
	}
	for {
		cur := c.inFlight.Load()
		if cur >= c.maxInFlight {
			return false
		}
		if c.inFlight.CompareAndSwap(cur, cur+1) {
			return true
		}
	}
}

// Release 归还一个已获取的并发槽位（带零值下限保护防止重复归还下溢）。
func (c *ConcurrencyLimiter) Release() {
	if c == nil {
		return
	}
	for {
		cur := c.inFlight.Load()
		if cur <= 0 {
			return
		}
		if c.inFlight.CompareAndSwap(cur, cur-1) {
			return
		}
	}
}

// InFlight 返回当前在途请求数。
func (c *ConcurrencyLimiter) InFlight() int64 {
	if c == nil {
		return 0
	}
	return c.inFlight.Load()
}

func isHealthMethod(fullMethod string) bool {
	return strings.HasPrefix(fullMethod, healthServicePrefix)
}

// RateLimitInterceptor 创建一元 RPC 限流拦截器（自动放行标准健康检查）。
func RateLimitInterceptor(lim RateLimiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if lim != nil && (info == nil || !isHealthMethod(info.FullMethod)) && !lim.Allow() {
			return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(ctx, req)
	}
}

// StreamRateLimitInterceptor 创建流式 RPC 限流拦截器（自动放行标准健康检查）。
func StreamRateLimitInterceptor(lim RateLimiter) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if lim != nil && (info == nil || !isHealthMethod(info.FullMethod)) && !lim.Allow() {
			return status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(srv, ss)
	}
}

// MethodRateLimitInterceptor 创建按方法维度的一元 RPC 限流拦截器（自动放行标准健康检查）。
func MethodRateLimitInterceptor(ml *MethodLimiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		method := ""
		if info != nil {
			method = info.FullMethod
		}
		if !isHealthMethod(method) && !ml.AllowMethod(method) {
			return nil, status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(ctx, req)
	}
}

// StreamMethodRateLimitInterceptor 创建按方法维度的流式 RPC 限流拦截器（自动放行标准健康检查）。
func StreamMethodRateLimitInterceptor(ml *MethodLimiter) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		method := ""
		if info != nil {
			method = info.FullMethod
		}
		if !isHealthMethod(method) && !ml.AllowMethod(method) {
			return status.Error(codes.ResourceExhausted, "rate limit exceeded")
		}
		return handler(srv, ss)
	}
}

// ConcurrencyLimitInterceptor 创建一元 RPC 最大并发在途数拦截器（自动放行标准健康检查）。
func ConcurrencyLimitInterceptor(cl *ConcurrencyLimiter) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		if info == nil || !isHealthMethod(info.FullMethod) {
			if !cl.Acquire() {
				return nil, status.Error(codes.ResourceExhausted, "max in-flight requests exceeded")
			}
			defer cl.Release()
		}
		return handler(ctx, req)
	}
}

// StreamConcurrencyLimitInterceptor 创建流式 RPC 最大并发在途数拦截器（自动放行标准健康检查）。
func StreamConcurrencyLimitInterceptor(cl *ConcurrencyLimiter) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if info == nil || !isHealthMethod(info.FullMethod) {
			if !cl.Acquire() {
				return status.Error(codes.ResourceExhausted, "max in-flight streams exceeded")
			}
			defer cl.Release()
		}
		return handler(srv, ss)
	}
}
