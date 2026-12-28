package retry

import (
	"context"
	"math/rand/v2"
	"time"

	"github.com/goairix/rpc/breaker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Policy 重试策略
type Policy struct {
	// MaxAttempts 最大尝试次数（包括首次请求）
	MaxAttempts uint
	// InitialBackoff 初始重试等待时间
	InitialBackoff time.Duration
	// MaxBackoff 最大重试等待时间
	MaxBackoff time.Duration
	// BackoffMultiplier 重试等待时间的增长倍数
	BackoffMultiplier float64
	// Jitter 退避抖动比例（范围 [0, 1]，默认 0.2 表示在 ±20% 范围内随机抖动，防止重试风暴）
	Jitter float64
	// DisableJitter 为 true 时禁用退避抖动
	DisableJitter bool
	// RetryableErrors 可重试的错误码列表
	RetryableErrors []codes.Code
}

const defaultRetryJitter = 0.2

// DefaultRetryPolicy 默认重试策略
// 仅对瞬态可用性与限流错误重试，避免在超时或内部异常时放大故障或重复执行非幂等操作。
var DefaultRetryPolicy = &Policy{
	MaxAttempts:       3,                      // 最多尝试3次（包括首次请求）
	InitialBackoff:    100 * time.Millisecond, // 首次重试等待100ms
	MaxBackoff:        1 * time.Second,        // 最大重试等待时间1秒
	BackoffMultiplier: 2.0,                    // 每次重试等待时间是上次的2倍
	Jitter:            defaultRetryJitter,     // ±20% 随机抖动，抑制惊群效应
	RetryableErrors: []codes.Code{
		codes.Unavailable,       // 服务不可用
		codes.ResourceExhausted, // 资源耗尽（如限流）
	},
}

func applyJitter(backoff time.Duration, jitter float64) time.Duration {
	if backoff <= 0 || jitter <= 0 {
		return backoff
	}
	if jitter > 1 {
		jitter = 1
	}
	// [1-jitter, 1+jitter] 均匀分布
	factor := (1 - jitter) + rand.Float64()*2*jitter
	d := time.Duration(float64(backoff) * factor)
	if d < 0 {
		return 0
	}
	return d
}

// Interceptor 创建重试拦截器
func Interceptor(policy *Policy) grpc.UnaryClientInterceptor {
	if policy == nil {
		policy = DefaultRetryPolicy
	}
	// 预构建可重试错误码集合，避免每次重试时线性查找
	retryableCodes := make(map[codes.Code]struct{}, len(policy.RetryableErrors))
	for _, code := range policy.RetryableErrors {
		retryableCodes[code] = struct{}{}
	}
	maxAttempts := policy.MaxAttempts
	if maxAttempts == 0 {
		maxAttempts = 1
	}
	initialBackoff := policy.InitialBackoff
	if initialBackoff < 0 {
		initialBackoff = 0
	}
	maxBackoff := policy.MaxBackoff
	if maxBackoff < 0 {
		maxBackoff = 0
	}
	multiplier := policy.BackoffMultiplier
	if multiplier <= 0 {
		multiplier = 1.0
	}
	jitter := policy.Jitter
	if policy.DisableJitter {
		jitter = 0
	} else if jitter == 0 {
		jitter = defaultRetryJitter
	}

	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var lastErr error
		backoff := initialBackoff

		for attempt := uint(0); attempt < maxAttempts; attempt++ {
			if ctxErr := ctx.Err(); ctxErr != nil {
				if lastErr != nil {
					return ctxErr
				}
				return ctxErr
			}

			err := invoker(ctx, method, req, reply, cc, opts...)
			if err == nil {
				return nil
			}

			lastErr = err
			// 熔断器打开时不重试，避免无效放大与冲击半开探测门控
			if breaker.IsCircuitOpen(err) {
				return err
			}
			if st, ok := status.FromError(err); ok {
				if _, retryable := retryableCodes[st.Code()]; !retryable {
					return err
				}
			}

			// 已达到最大尝试次数
			if attempt == maxAttempts-1 {
				break
			}

			waitDuration := applyJitter(backoff, jitter)
			if maxBackoff > 0 && waitDuration > maxBackoff {
				waitDuration = maxBackoff
			}

			if waitDuration > 0 {
				timer := time.NewTimer(waitDuration)
				select {
				case <-ctx.Done():
					if !timer.Stop() {
						select {
						case <-timer.C:
						default:
						}
					}
					return ctx.Err()
				case <-timer.C:
				}
			} else if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}

			if backoff > 0 {
				next := time.Duration(float64(backoff) * multiplier)
				if maxBackoff > 0 && (next > maxBackoff || next < 0) {
					next = maxBackoff
				}
				backoff = next
			}
		}

		return lastErr
	}
}
