package breaker

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	rpcError "github.com/goairix/rpc/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestInterceptorReturnsUnavailableWhenCircuitIsOpen(t *testing.T) {
	cb := NewCircuitBreaker(
		WithFailureThreshold(1),
		WithTimeout(time.Hour),
	)
	interceptor := Interceptor(cb)
	invocations := 0
	invoker := func(
		context.Context,
		string,
		interface{},
		interface{},
		*grpc.ClientConn,
		...grpc.CallOption,
	) error {
		invocations++
		return errors.New("upstream failed")
	}

	if err := interceptor(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		invoker,
	); err == nil {
		t.Fatal("first failed request returned nil")
	}
	err := interceptor(
		context.Background(),
		"/users.Get",
		nil,
		nil,
		nil,
		invoker,
	)
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("open circuit status = %s, want %s", status.Code(err), codes.Unavailable)
	}
	if invocations != 1 {
		t.Fatalf("upstream invocations = %d, want 1", invocations)
	}
}

func TestCircuitBreakerAllowsOneHalfOpenProbeAtATime(t *testing.T) {
	synctest.Test(t, testOneHalfOpenProbe)
}

func testOneHalfOpenProbe(t *testing.T) {
	cb := NewCircuitBreaker(
		WithFailureThreshold(1),
		WithSuccessThreshold(1),
		WithTimeout(time.Nanosecond),
	)
	fallback := func(err error) error {
		if err == nil {
			return errCircuitOpen
		}
		return err
	}
	if err := cb.Execute(
		context.Background(),
		func() error { return errors.New("upstream failed") },
		fallback,
	); err == nil {
		t.Fatal("failed request returned nil")
	}

	// 让测试时钟越过开路超时，再发起半开探测。
	time.Sleep(2 * time.Nanosecond)
	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	probeDone := make(chan error, 1)
	go func() {
		probeDone <- cb.Execute(
			context.Background(),
			func() error {
				close(probeStarted)
				<-releaseProbe
				return nil
			},
			fallback,
		)
	}()
	select {
	case <-probeStarted:
	case <-time.After(time.Second):
		t.Fatal("half-open probe did not start")
	}

	secondRunCalled := false
	err := cb.Execute(
		context.Background(),
		func() error {
			secondRunCalled = true
			return nil
		},
		fallback,
	)
	if !errors.Is(err, errCircuitOpen) {
		t.Fatalf("second half-open request error = %v, want circuit-open error", err)
	}
	if secondRunCalled {
		t.Fatal("second half-open request reached upstream")
	}

	close(releaseProbe)
	if err := <-probeDone; err != nil {
		t.Fatalf("half-open probe error = %v", err)
	}
}

func TestClosedRequestCannotCompleteHalfOpenTransition(t *testing.T) {
	synctest.Test(t, testStaleClosedRequest)
}

func testStaleClosedRequest(t *testing.T) {
	cb := NewCircuitBreaker(
		WithFailureThreshold(1),
		WithSuccessThreshold(1),
		WithTimeout(time.Nanosecond),
	)
	fallback := func(err error) error {
		if err == nil {
			return errCircuitOpen
		}
		return err
	}

	slowStarted := make(chan struct{})
	releaseSlow := make(chan struct{})
	slowDone := make(chan error, 1)
	go func() {
		slowDone <- cb.Execute(
			context.Background(),
			func() error {
				close(slowStarted)
				<-releaseSlow
				return nil
			},
			fallback,
		)
	}()
	<-slowStarted

	if err := cb.Execute(
		context.Background(),
		func() error { return errors.New("trip breaker") },
		fallback,
	); err == nil {
		t.Fatal("failed request returned nil")
	}

	// 让测试时钟越过开路超时，再发起半开探测。
	time.Sleep(2 * time.Nanosecond)
	probeStarted := make(chan struct{})
	releaseProbe := make(chan struct{})
	probeDone := make(chan error, 1)
	go func() {
		probeDone <- cb.Execute(
			context.Background(),
			func() error {
				close(probeStarted)
				<-releaseProbe
				return nil
			},
			fallback,
		)
	}()
	select {
	case <-probeStarted:
	case <-time.After(time.Second):
		t.Fatal("half-open probe did not start")
	}

	close(releaseSlow)
	if err := <-slowDone; err != nil {
		t.Fatalf("slow closed-state request error = %v", err)
	}
	if state := cb.State(); state != StateHalfOpen {
		t.Fatalf("state after stale success = %v, want half-open", state)
	}

	runCalled := false
	err := cb.Execute(
		context.Background(),
		func() error {
			runCalled = true
			return nil
		},
		fallback,
	)
	if !errors.Is(err, errCircuitOpen) {
		t.Fatalf("concurrent half-open request error = %v", err)
	}
	if runCalled {
		t.Fatal("stale success released the half-open probe gate")
	}

	close(releaseProbe)
	if err := <-probeDone; err != nil {
		t.Fatalf("half-open probe error = %v", err)
	}
}

func BenchmarkCircuitBreakerSuccessParallel(b *testing.B) {
	cb := NewCircuitBreaker()
	ctx := context.Background()
	run := func() error { return nil }
	fallback := func(err error) error { return err }

	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if err := cb.Execute(ctx, run, fallback); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestCircuitBreakerNilFallbackAndOptionGuards(t *testing.T) {
	cb := NewCircuitBreaker(
		WithFailureThreshold(0),
		WithSuccessThreshold(0),
		WithIsFailureFunc(nil),
		WithTimeout(time.Hour),
	)
	wantErr := errors.New("boom")
	if err := cb.Execute(context.Background(), func() error { return wantErr }, nil); !errors.Is(err, wantErr) {
		t.Fatalf("first err = %v, want %v", err, wantErr)
	}
	if err := cb.Execute(context.Background(), func() error { return nil }, nil); !IsCircuitOpen(err) {
		t.Fatalf("open circuit err = %v, want ErrCircuitOpen", err)
	}
}

func TestCircuitBreakerBusinessErrorAndCanceledDoNotTrip(t *testing.T) {
	cb := NewCircuitBreaker(WithFailureThreshold(1), WithTimeout(time.Hour))
	bizErr := rpcError.FromError(rpcError.NewBusiness(codes.FailedPrecondition, "INSUFFICIENT_BALANCE", "insufficient balance"))
	for range 3 {
		err := cb.Execute(context.Background(), func() error { return bizErr }, nil)
		if !errors.Is(err, bizErr) {
			t.Fatalf("err = %v, want %v", err, bizErr)
		}
	}
	if cb.State() != StateClosed {
		t.Fatalf("state after business errors = %v, want Closed", cb.State())
	}

	// 调用方主动取消不应误触发下游熔断。
	for _, cancelErr := range []error{context.Canceled, status.Error(codes.Canceled, "client canceled")} {
		err := cb.Execute(context.Background(), func() error { return cancelErr }, nil)
		if !errors.Is(err, cancelErr) {
			t.Fatalf("cancel err = %v, want %v", err, cancelErr)
		}
	}
	if cb.State() != StateClosed {
		t.Fatalf("state after canceled errors = %v, want Closed", cb.State())
	}
}

func TestCircuitBreakerHalfOpenRetryInterval(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cb := NewCircuitBreaker(
			WithFailureThreshold(1),
			WithSuccessThreshold(2),
			WithTimeout(10*time.Millisecond),
			WithHalfOpenRetryInterval(50*time.Millisecond),
		)
		_ = cb.Execute(context.Background(), func() error { return errors.New("fail") }, nil)
		time.Sleep(11 * time.Millisecond)

		// 第一次半开探测立即允许
		if err := cb.Execute(context.Background(), func() error { return nil }, nil); err != nil {
			t.Fatalf("first probe err = %v", err)
		}
		if cb.State() != StateHalfOpen {
			t.Fatalf("state = %v, want HalfOpen", cb.State())
		}

		// 间隔未满时应被拒绝
		if err := cb.Execute(context.Background(), func() error { return nil }, nil); !IsCircuitOpen(err) {
			t.Fatalf("probe within retry interval err = %v, want ErrCircuitOpen", err)
		}

		// 经过探测间隔后第二次探测成功并关闭熔断器
		time.Sleep(51 * time.Millisecond)
		if err := cb.Execute(context.Background(), func() error { return nil }, nil); err != nil {
			t.Fatalf("second probe err = %v", err)
		}
		if cb.State() != StateClosed {
			t.Fatalf("state after second probe = %v, want Closed", cb.State())
		}
	})
}

func TestDefaultIsFailureExcludesStandardClientErrors(t *testing.T) {
	for _, code := range []codes.Code{
		codes.Canceled,
		codes.InvalidArgument,
		codes.NotFound,
		codes.AlreadyExists,
		codes.PermissionDenied,
		codes.Unauthenticated,
		codes.FailedPrecondition,
		codes.OutOfRange,
	} {
		if DefaultIsFailure(status.Error(code, "client fault")) {
			t.Fatalf("DefaultIsFailure(%v) = true, want false", code)
		}
	}
	for _, code := range []codes.Code{
		codes.Unavailable,
		codes.Internal,
		codes.DeadlineExceeded,
		codes.ResourceExhausted,
	} {
		if !DefaultIsFailure(status.Error(code, "server fault")) {
			t.Fatalf("DefaultIsFailure(%v) = false, want true", code)
		}
	}
}
