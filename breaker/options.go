package breaker

import "time"

// Option 断路器配置选项
type Option func(*circuitBreaker)

// WithFailureThreshold 设置故障阈值
func WithFailureThreshold(threshold uint32) Option {
	return func(cb *circuitBreaker) {
		cb.failureThreshold = threshold
	}
}

// WithSuccessThreshold 设置成功阈值
func WithSuccessThreshold(threshold uint32) Option {
	return func(cb *circuitBreaker) {
		cb.successThreshold = threshold
	}
}

// WithTimeout 设置超时时间
func WithTimeout(timeout time.Duration) Option {
	return func(cb *circuitBreaker) {
		if timeout > 0 {
			cb.timeout = timeout
		}
	}
}

// WithHalfOpenRetryInterval 设置半开状态探测间隔
func WithHalfOpenRetryInterval(interval time.Duration) Option {
	return func(cb *circuitBreaker) {
		if interval >= 0 {
			cb.halfOpenRetryInterval = interval
		}
	}
}

// WithIsFailureFunc 设置错误判断函数
func WithIsFailureFunc(f func(err error) bool) Option {
	return func(cb *circuitBreaker) {
		if f != nil {
			cb.isFailureFunc = f
		}
	}
}
