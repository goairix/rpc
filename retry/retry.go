package retry

import (
	"context"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/goairix/rpc/breaker"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Budget 控制全局/服务级重试预算，防止故障期间重试流量引发级联雪崩。
// 每次正常请求存入 retryRatio 个重试令牌，并按 minRetriesPerSec 提供低 QPS 保底补充。
type Budget struct {
	mu               sync.Mutex
	tokens           float64
	maxTokens        float64
	minRetriesPerSec float64
	retryRatio       float64
	lastRefill       time.Time
}

// NewBudget 创建重试预算。
// ttl 决定预算桶上限时间窗口（默认 10s），minRetriesPerSec 为低流量时的每秒保底重试配额，
// retryRatio 为每次原始请求补充的重试比例（典型值 0.2 表示最多 20% 重试流量）。
func NewBudget(ttl time.Duration, minRetriesPerSec, retryRatio float64) *Budget {
	if ttl <= 0 {
		ttl = 10 * time.Second
	}
	if minRetriesPerSec < 0 {
		minRetriesPerSec = 0
	}
	if retryRatio < 0 {
		retryRatio = 0
	}
	maxTokens := minRetriesPerSec * ttl.Seconds()
	initialTokens := maxTokens
	if maxTokens < 1 {
		if retryRatio > 0 {
			// 纯比例预算（minRetriesPerSec == 0）允许基于请求流量累积突发表，避免上限卡死在 1
			maxTokens = 100
			initialTokens = 0
		} else {
			maxTokens = 1
			initialTokens = 1
		}
	}
	return &Budget{
		tokens:           initialTokens,
		maxTokens:        maxTokens,
		minRetriesPerSec: minRetriesPerSec,
		retryRatio:       retryRatio,
		lastRefill:       time.Now(),
	}
}

func (b *Budget) refillLocked(now time.Time) {
	if b.minRetriesPerSec <= 0 {
		b.lastRefill = now
		return
	}
	elapsed := now.Sub(b.lastRefill).Seconds()
	if elapsed > 0 {
		b.tokens += elapsed * b.minRetriesPerSec
		if b.tokens > b.maxTokens {
			b.tokens = b.maxTokens
		}
		b.lastRefill = now
	}
}

// RecordRequest 记录一次原始请求并按比例补充重试令牌。
func (b *Budget) RecordRequest() {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.refillLocked(time.Now())
	b.tokens += b.retryRatio
	if b.tokens > b.maxTokens {
		b.tokens = b.maxTokens
	}
	b.mu.Unlock()
}

// AllowRetry 判断当前重试预算是否充足，充足时扣减 1 个重试令牌。
func (b *Budget) AllowRetry() bool {
	if b == nil {
		return true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.refillLocked(time.Now())
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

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
	// Jitter 退避抖动比例（范围 [0, 1]，默认 0.2 表示 ±20% 随机抖动，防止重试风暴）
	Jitter float64
	// DisableJitter 为 true 时禁用退避抖动
	DisableJitter bool
	// RetryableErrors 可重试的错误码列表（ShouldRetry 为 nil 时生效）
	RetryableErrors []codes.Code
	// ShouldRetry 可选自定义判定函数（支持按方法幂等性精细控制重试）
	ShouldRetry func(method string, err error) bool
	// Budget 可选重试预算，用于限制故障期重试流量放大
	Budget *Budget
}

const defaultRetryJitter = 0.2

// DefaultRetryPolicy 默认重试策略。
// 仅对瞬态可用性与限流错误重试，避免在超时或内部异常时放大故障或重复执行非幂等操作。
var DefaultRetryPolicy = &Policy{
	MaxAttempts:       3,
	InitialBackoff:    100 * time.Millisecond,
	MaxBackoff:        1 * time.Second,
	BackoffMultiplier: 2.0,
	Jitter:            defaultRetryJitter,
	RetryableErrors: []codes.Code{
		codes.Unavailable,
		codes.ResourceExhausted,
	},
}

func applyJitter(backoff time.Duration, jitter float64) time.Duration {
	if backoff <= 0 || jitter <= 0 {
		return backoff
	}
	if jitter > 1 {
		jitter = 1
	}
	factor := (1 - jitter) + rand.Float64()*2*jitter
	d := time.Duration(float64(backoff) * factor)
	if d < 0 {
		return 0
	}
	return d
}

// Interceptor 创建一元 RPC 重试拦截器。
func Interceptor(policy *Policy) grpc.UnaryClientInterceptor {
	if policy == nil {
		policy = DefaultRetryPolicy
	}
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
	shouldRetry := policy.ShouldRetry
	budget := policy.Budget

	return func(ctx context.Context, method string, req, reply interface{}, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		if budget != nil {
			budget.RecordRequest()
		}

		var lastErr error
		backoff := initialBackoff

		for attempt := uint(0); attempt < maxAttempts; attempt++ {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}

			err := invoker(ctx, method, req, reply, cc, opts...)
			if err == nil {
				return nil
			}

			lastErr = err
			if breaker.IsCircuitOpen(err) {
				return err
			}
			if shouldRetry != nil {
				if !shouldRetry(method, err) {
					return err
				}
			} else {
				st, ok := status.FromError(err)
				if !ok {
					return err
				}
				if _, retryable := retryableCodes[st.Code()]; !retryable {
					return err
				}
			}

			if attempt == maxAttempts-1 {
				break
			}
			if budget != nil && !budget.AllowRetry() {
				return lastErr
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
				nextFloat := float64(backoff) * multiplier
				var next time.Duration
				if nextFloat >= float64(time.Duration(1<<62)) {
					next = time.Duration(1 << 62)
				} else {
					next = time.Duration(nextFloat)
				}
				if maxBackoff > 0 && next > maxBackoff {
					next = maxBackoff
				}
				backoff = next
			}
		}

		return lastErr
	}
}
