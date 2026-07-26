package breaker

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	rpcError "github.com/dysodeng/rpc/errors"
)

// State 断路器状态
type State int

const (
	StateClosed   State = iota // 关闭状态（允许请求）
	StateHalfOpen              // 半开状态（允许部分请求尝试）
	StateOpen                  // 开启状态（阻止请求）
)

// CircuitBreaker 断路器接口
type CircuitBreaker interface {
	// Execute 执行请求
	Execute(ctx context.Context, run func() error, fallback func(error) error) error
	// State 获取当前状态
	State() State
}

type circuitBreaker struct {
	transitionMu sync.Mutex

	phase                 atomic.Uint64
	failureThreshold      uint32
	successThreshold      uint32
	failureCount          atomic.Uint64
	successCount          atomic.Uint64
	halfOpenProbeInFlight atomic.Bool
	timeout               time.Duration
	lastStateChangeUnixNS atomic.Int64
	halfOpenRetryInterval time.Duration
	isFailureFunc         func(err error) bool // 添加错误判断函数
}

const circuitBreakerStateBits = 2

func NewCircuitBreaker(options ...Option) CircuitBreaker {
	cb := &circuitBreaker{
		failureThreshold:      5,                // 默认5次失败触发断路
		successThreshold:      3,                // 默认3次成功恢复服务
		timeout:               time.Second * 10, // 默认10秒超时
		halfOpenRetryInterval: time.Second * 5,  // 默认5秒重试间隔
		isFailureFunc:         DefaultIsFailure, // 设置默认错误判断函数
	}

	for _, option := range options {
		option(cb)
	}

	return cb
}

// DefaultIsFailure 默认错误判断函数
func DefaultIsFailure(err error) bool {
	if err == nil {
		return false
	}

	// 转换为 rpc 错误
	rpcErr := rpcError.ToError(err)
	var e *rpcError.Error
	if errors.As(rpcErr, &e) {
		// 业务错误码范围判断
		if e.Code >= 11000 && e.Code < 20000 {
			return false // 业务错误不计入失败
		}
	}
	return true // 其他错误计入失败
}

func (cb *circuitBreaker) Execute(ctx context.Context, run func() error, fallback func(error) error) error {
	admissionPhase := cb.phase.Load()
	state := stateFromPhase(admissionPhase)

	// 如果断路器打开，先判断是否需要进入半开状态
	if state == StateOpen {
		lastStateChange := time.Unix(
			0,
			cb.lastStateChangeUnixNS.Load(),
		)
		if time.Since(lastStateChange) > cb.timeout {
			cb.transitionMu.Lock()
			currentPhase := cb.phase.Load()
			if stateFromPhase(currentPhase) == StateOpen {
				cb.toHalfOpen(currentPhase)
			}
			admissionPhase = cb.phase.Load()
			cb.transitionMu.Unlock()
		} else {
			return fallback(nil)
		}
	}

	state = stateFromPhase(admissionPhase)
	if state == StateOpen {
		return fallback(nil)
	}
	if state == StateHalfOpen {
		if !cb.halfOpenProbeInFlight.CompareAndSwap(false, true) {
			return fallback(nil)
		}
		defer cb.halfOpenProbeInFlight.Store(false)
	}

	// 执行请求
	err := run()

	// 如果是业务错误，直接返回，不影响断路器状态
	if err != nil && !cb.isFailureFunc(err) {
		return err
	}

	if err != nil {
		return cb.onFailure(admissionPhase, err, fallback)
	}

	return cb.onSuccess(admissionPhase)
}

func (cb *circuitBreaker) State() State {
	return stateFromPhase(cb.phase.Load())
}

func (cb *circuitBreaker) onSuccess(admissionPhase uint64) error {
	switch stateFromPhase(admissionPhase) {
	case StateHalfOpen:
		count, current := cb.incrementCount(
			&cb.successCount,
			admissionPhase,
		)
		if current && count >= cb.successThreshold {
			cb.transitionMu.Lock()
			if cb.phase.Load() == admissionPhase &&
				cb.countForPhase(
					&cb.successCount,
					admissionPhase,
				) >= cb.successThreshold {
				cb.toClosed(admissionPhase)
			}
			cb.transitionMu.Unlock()
		}
	case StateClosed:
		cb.resetCount(&cb.failureCount, admissionPhase)
	default:
	}
	return nil
}

func (cb *circuitBreaker) onFailure(
	admissionPhase uint64,
	err error,
	fallback func(error) error,
) error {
	switch stateFromPhase(admissionPhase) {
	case StateClosed:
		count, current := cb.incrementCount(
			&cb.failureCount,
			admissionPhase,
		)
		if current && count >= cb.failureThreshold {
			cb.transitionMu.Lock()
			if cb.phase.Load() == admissionPhase &&
				cb.countForPhase(
					&cb.failureCount,
					admissionPhase,
				) >= cb.failureThreshold {
				cb.toOpen(admissionPhase)
			}
			cb.transitionMu.Unlock()
		}
	case StateHalfOpen:
		cb.transitionMu.Lock()
		if cb.phase.Load() == admissionPhase {
			cb.toOpen(admissionPhase)
		}
		cb.transitionMu.Unlock()
	default:
	}
	return fallback(err)
}

func (cb *circuitBreaker) incrementCount(
	counter *atomic.Uint64,
	admissionPhase uint64,
) (uint32, bool) {
	generation := uint32(admissionPhase >> circuitBreakerStateBits)
	for {
		if cb.phase.Load() != admissionPhase {
			return 0, false
		}
		current := counter.Load()
		count := uint32(current)
		if uint32(current>>32) != generation {
			count = 0
		}
		if count != ^uint32(0) {
			count++
		}
		next := uint64(generation)<<32 | uint64(count)
		if counter.CompareAndSwap(current, next) {
			return count, cb.phase.Load() == admissionPhase
		}
	}
}

func (cb *circuitBreaker) resetCount(
	counter *atomic.Uint64,
	admissionPhase uint64,
) {
	generation := uint32(admissionPhase >> circuitBreakerStateBits)
	for {
		if cb.phase.Load() != admissionPhase {
			return
		}
		current := counter.Load()
		if uint32(current>>32) != generation || uint32(current) == 0 {
			return
		}
		if counter.CompareAndSwap(current, uint64(generation)<<32) {
			return
		}
	}
}

func (cb *circuitBreaker) countForPhase(
	counter *atomic.Uint64,
	phase uint64,
) uint32 {
	current := counter.Load()
	if uint32(current>>32) !=
		uint32(phase>>circuitBreakerStateBits) {
		return 0
	}
	return uint32(current)
}

func (cb *circuitBreaker) toClosed(currentPhase uint64) {
	cb.lastStateChangeUnixNS.Store(time.Now().UnixNano())
	cb.phase.Store(nextCircuitBreakerPhase(currentPhase, StateClosed))
}

func (cb *circuitBreaker) toOpen(currentPhase uint64) {
	cb.lastStateChangeUnixNS.Store(time.Now().UnixNano())
	cb.phase.Store(nextCircuitBreakerPhase(currentPhase, StateOpen))
}

func (cb *circuitBreaker) toHalfOpen(currentPhase uint64) {
	cb.lastStateChangeUnixNS.Store(time.Now().UnixNano())
	cb.phase.Store(nextCircuitBreakerPhase(currentPhase, StateHalfOpen))
}

func stateFromPhase(phase uint64) State {
	return State(phase & ((1 << circuitBreakerStateBits) - 1))
}

func nextCircuitBreakerPhase(current uint64, state State) uint64 {
	generation := uint32(current>>circuitBreakerStateBits) + 1
	return uint64(generation)<<circuitBreakerStateBits | uint64(state)
}
