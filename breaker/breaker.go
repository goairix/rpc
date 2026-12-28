package breaker

import (
	"context"
	stderrors "errors"
	"sync"
	"sync/atomic"
	"time"

	rpcError "github.com/goairix/rpc/errors"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

	startTime                time.Time
	phase                    atomic.Uint64
	failureThreshold         uint32
	successThreshold         uint32
	failureCount             atomic.Uint64
	successCount             atomic.Uint64
	halfOpenProbeInFlight    atomic.Bool
	lastHalfOpenProbeNS      atomic.Int64
	timeout                  time.Duration
	lastStateChangeElapsedNS atomic.Int64
	halfOpenRetryInterval    time.Duration
	isFailureFunc            func(err error) bool // 错误判断函数
}

const circuitBreakerStateBits = 2

func NewCircuitBreaker(options ...Option) CircuitBreaker {
	cb := &circuitBreaker{
		startTime:             time.Now(),
		failureThreshold:      5,                // 默认5次失败触发断路
		successThreshold:      3,                // 默认3次成功恢复服务
		timeout:               time.Second * 10, // 默认10秒超时
		halfOpenRetryInterval: 0,                // 默认不额外延迟串行探测；显式配置后生效
		isFailureFunc:         DefaultIsFailure, // 设置默认错误判断函数
	}
	cb.lastHalfOpenProbeNS.Store(-1)

	for _, option := range options {
		if option != nil {
			option(cb)
		}
	}
	if cb.failureThreshold < 1 {
		cb.failureThreshold = 1
	}
	if cb.successThreshold < 1 {
		cb.successThreshold = 1
	}
	if cb.isFailureFunc == nil {
		cb.isFailureFunc = DefaultIsFailure
	}

	return cb
}

// DefaultIsFailure 默认错误判断函数。
// 业务错误、调用方主动取消以及标准客户端 4xx 语义错误（InvalidArgument/NotFound 等）不计入下游服务故障，
// 防止外部非法参数请求触发全服务熔断 DoS。
func DefaultIsFailure(err error) bool {
	if err == nil {
		return false
	}
	if stderrors.Is(err, context.Canceled) {
		return false
	}
	switch status.Code(err) {
	case codes.Canceled,
		codes.InvalidArgument,
		codes.NotFound,
		codes.AlreadyExists,
		codes.PermissionDenied,
		codes.Unauthenticated,
		codes.FailedPrecondition,
		codes.OutOfRange:
		return false
	}
	return !rpcError.IsBusinessError(err)
}

func invokeFallback(fallback func(error) error, err error) error {
	if fallback != nil {
		return fallback(err)
	}
	if err == nil {
		return ErrCircuitOpen
	}
	return err
}

func (cb *circuitBreaker) nowElapsedNS() int64 {
	return int64(time.Since(cb.startTime))
}

func (cb *circuitBreaker) elapsedSinceStateChange() time.Duration {
	return time.Duration(cb.nowElapsedNS() - cb.lastStateChangeElapsedNS.Load())
}

func (cb *circuitBreaker) Execute(ctx context.Context, run func() error, fallback func(error) error) error {
	admissionPhase := cb.phase.Load()
	state := stateFromPhase(admissionPhase)

	// 如果断路器打开，先基于单调时钟判断是否达到半开条件
	if state == StateOpen {
		if cb.elapsedSinceStateChange() > cb.timeout {
			cb.transitionMu.Lock()
			currentPhase := cb.phase.Load()
			if stateFromPhase(currentPhase) == StateOpen &&
				cb.elapsedSinceStateChange() > cb.timeout {
				cb.toHalfOpen(currentPhase)
			}
			admissionPhase = cb.phase.Load()
			cb.transitionMu.Unlock()
		} else {
			return invokeFallback(fallback, nil)
		}
	}

	state = stateFromPhase(admissionPhase)
	if state == StateOpen {
		return invokeFallback(fallback, nil)
	}
	halfOpenProbe := false
	releaseHalfOpen := func() {
		if !halfOpenProbe {
			return
		}
		halfOpenProbe = false
		if cb.halfOpenRetryInterval > 0 && cb.phase.Load() == admissionPhase {
			cb.lastHalfOpenProbeNS.Store(cb.nowElapsedNS())
		}
		cb.halfOpenProbeInFlight.Store(false)
	}
	if state == StateHalfOpen {
		if cb.halfOpenRetryInterval > 0 {
			if lastProbe := cb.lastHalfOpenProbeNS.Load(); lastProbe >= 0 &&
				time.Duration(cb.nowElapsedNS()-lastProbe) < cb.halfOpenRetryInterval {
				return invokeFallback(fallback, nil)
			}
		}
		if !cb.halfOpenProbeInFlight.CompareAndSwap(false, true) {
			return invokeFallback(fallback, nil)
		}
		halfOpenProbe = true
		defer releaseHalfOpen()
	}

	// 执行请求
	err := run()

	// 在调用状态转移或慢 fallback 前尽早释放探测标记，避免跨代次覆写或阻塞后续探测
	releaseHalfOpen()

	// 如果是业务错误或客户端错误，直接返回，不影响断路器状态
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
	return invokeFallback(fallback, err)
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
	cb.lastStateChangeElapsedNS.Store(cb.nowElapsedNS())
	cb.lastHalfOpenProbeNS.Store(-1)
	cb.phase.Store(nextCircuitBreakerPhase(currentPhase, StateClosed))
}

func (cb *circuitBreaker) toOpen(currentPhase uint64) {
	cb.lastStateChangeElapsedNS.Store(cb.nowElapsedNS())
	cb.lastHalfOpenProbeNS.Store(-1)
	cb.phase.Store(nextCircuitBreakerPhase(currentPhase, StateOpen))
}

func (cb *circuitBreaker) toHalfOpen(currentPhase uint64) {
	cb.lastStateChangeElapsedNS.Store(cb.nowElapsedNS())
	cb.lastHalfOpenProbeNS.Store(-1)
	cb.phase.Store(nextCircuitBreakerPhase(currentPhase, StateHalfOpen))
}

func stateFromPhase(phase uint64) State {
	return State(phase & ((1 << circuitBreakerStateBits) - 1))
}

func nextCircuitBreakerPhase(current uint64, state State) uint64 {
	generation := uint32(current>>circuitBreakerStateBits) + 1
	return uint64(generation)<<circuitBreakerStateBits | uint64(state)
}
