package errors

import (
	"context"
	stderrors "errors"
	"fmt"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/wrapperspb"
)

func TestErrorInfoWireRoundTripAndSanitize(t *testing.T) {
	biz := NewBusiness(codes.FailedPrecondition, "INSUFFICIENT_BALANCE", "balance too low").
		WithDomain("order.service").
		WithMetadata(map[string]string{"account": "a1"}).
		WithDetails(wrapperspb.String("extra=1"))

	wireErr := FromErrorSanitized(biz)
	if status.Code(wireErr) != codes.FailedPrecondition {
		t.Fatalf("wire code = %v, want FailedPrecondition", status.Code(wireErr))
	}
	if !IsBusinessError(wireErr) {
		t.Fatal("wire business error not detected by IsBusinessError")
	}

	parsed, ok := ToError(wireErr)
	if !ok {
		t.Fatal("ToError returned ok=false for gRPC status error")
	}
	if !parsed.Business || parsed.Code != codes.FailedPrecondition ||
		parsed.Reason != "INSUFFICIENT_BALANCE" || parsed.Domain != "order.service" ||
		parsed.Message != "balance too low" || parsed.Metadata["account"] != "a1" {
		t.Fatalf("parsed = %+v", parsed)
	}
	if _, leaked := parsed.Metadata[businessErrorClassKey]; leaked {
		t.Fatalf("internal class marker leaked into Metadata: %v", parsed.Metadata)
	}
	if len(parsed.Details) != 1 {
		t.Fatalf("extra details len = %d, want 1", len(parsed.Details))
	}

	plainWire := FromErrorSanitized(stderrors.New("pg: password authentication failed"))
	if status.Code(plainWire) != codes.Unknown || status.Convert(plainWire).Message() != "internal server error" {
		t.Fatalf("sanitized plain error = %v", plainWire)
	}
}

func TestFromErrorPreservesStandardGRPCStatusAndContext(t *testing.T) {
	st, err := status.New(codes.NotFound, "user not found").
		WithDetails(wrapperspb.String("user_id=42"))
	if err != nil {
		t.Fatal(err)
	}
	got := FromError(fmt.Errorf("lookup: %w", st.Err()))
	if status.Code(got) != codes.NotFound {
		t.Fatalf("code = %v, want NotFound", status.Code(got))
	}
	if IsBusinessError(got) {
		t.Fatal("standard NotFound misclassified as business error")
	}

	if got := FromError(fmt.Errorf("downstream: %w", context.Canceled)); status.Code(got) != codes.Canceled {
		t.Fatalf("canceled code = %v, want Canceled", status.Code(got))
	}
	if got := FromError(fmt.Errorf("downstream: %w", context.DeadlineExceeded)); status.Code(got) != codes.DeadlineExceeded {
		t.Fatalf("deadline code = %v, want DeadlineExceeded", status.Code(got))
	}

	sysErr := New(codes.Internal, "DB_TIMEOUT", "database timeout")
	if IsBusinessError(FromError(sysErr)) {
		t.Fatal("system Error misclassified as business error")
	}
	parsedSys, ok := ToError(FromError(sysErr))
	if !ok || parsedSys.Business || parsedSys.Reason != "DB_TIMEOUT" {
		t.Fatalf("parsedSys = %+v, ok=%v", parsedSys, ok)
	}
}

func TestErrorHandlingInterceptors(t *testing.T) {
	_, err := ErrorHandlingInterceptor(true)(
		context.Background(),
		nil,
		&grpc.UnaryServerInfo{FullMethod: "/test.Svc/Call"},
		func(context.Context, any) (any, error) {
			return nil, stderrors.New("secret-db-err")
		},
	)
	if status.Code(err) != codes.Unknown || status.Convert(err).Message() != "internal server error" {
		t.Fatalf("unary sanitized err = %v", err)
	}

	streamErr := StreamErrorHandlingInterceptor(true)(
		nil,
		nil,
		&grpc.StreamServerInfo{FullMethod: "/test.Svc/Stream"},
		func(any, grpc.ServerStream) error {
			return stderrors.New("secret-stream-err")
		},
	)
	if status.Code(streamErr) != codes.Unknown || status.Convert(streamErr).Message() != "internal server error" {
		t.Fatalf("stream sanitized err = %v", streamErr)
	}
}

func BenchmarkIsBusinessErrorNonErrorInfo(b *testing.B) {
	err := status.Error(codes.Unavailable, "upstream unavailable")
	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		if IsBusinessError(err) {
			b.Fatal("unexpected true")
		}
	}
}

type okStatusError struct{}

func (okStatusError) Error() string              { return "fake ok error" }
func (okStatusError) GRPCStatus() *status.Status { return status.New(codes.OK, "should not be ok") }

func TestSanitizationAndEdgeCaseHardening(t *testing.T) {
	// 1. 包装 context 错误脱敏不得泄露内网地址
	wrappedTimeout := fmt.Errorf("postgres 10.0.0.5 query failed: %w", context.DeadlineExceeded)
	sanitized := FromErrorSanitized(wrappedTimeout)
	if status.Code(sanitized) != codes.DeadlineExceeded || status.Convert(sanitized).Message() != context.DeadlineExceeded.Error() {
		t.Fatalf("sanitized wrapped deadline = %v, want fixed message", sanitized)
	}

	// 2. 包装 gRPC status 错误脱敏不得泄露外层敏感上下文
	wrappedGRPC := fmt.Errorf("secret db host 10.0.0.9: %w", status.Error(codes.Unavailable, "upstream down"))
	sanitizedGRPC := FromErrorSanitized(wrappedGRPC)
	if status.Convert(sanitizedGRPC).Message() != "upstream down" {
		t.Fatalf("sanitized wrapped gRPC = %v, leaked outer wrapper", sanitizedGRPC)
	}

	// 3. 自定义 GRPCStatus 返回 codes.OK 的非 nil 错误不得静默变 nil
	if got := FromError(okStatusError{}); got == nil || status.Code(got) != codes.Unknown {
		t.Fatalf("FromError(okStatusError) = %v, want Unknown error", got)
	}

	// 4. 非业务 Error 不得通过 Metadata 伪造业务错误
	spoofed := New(codes.Internal, "SYS", "sys err").WithMetadata(map[string]string{businessErrorClassKey: businessErrorClassValue})
	if IsBusinessError(FromError(spoofed)) {
		t.Fatal("non-business error spoofed business class via Metadata")
	}

	// 5. typed-nil *Error 不得 panic
	var nilErr *Error
	var errIface error = nilErr
	if IsBusinessError(errIface) {
		t.Fatal("typed-nil *Error reported as business error")
	}
	if parsed, ok := ToError(errIface); parsed != nil || ok {
		t.Fatalf("ToError(typed-nil) = (%v, %v), want (nil, false)", parsed, ok)
	}
}
