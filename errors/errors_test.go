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

func TestFromErrorPreservesStandardGRPCStatus(t *testing.T) {
	st, err := status.New(codes.FailedPrecondition, "insufficient stock").
		WithDetails(wrapperspb.String("product_id=1"))
	if err != nil {
		t.Fatalf("WithDetails: %v", err)
	}

	got := FromError(st.Err())
	gotSt, ok := status.FromError(got)
	if !ok {
		t.Fatalf("expected gRPC status error, got %T: %v", got, got)
	}
	if gotSt.Code() != codes.FailedPrecondition {
		t.Fatalf("code = %v, want %v", gotSt.Code(), codes.FailedPrecondition)
	}
	if gotSt.Message() != "insufficient stock" {
		t.Fatalf("message = %q, want %q", gotSt.Message(), "insufficient stock")
	}
	if len(gotSt.Details()) != 1 {
		t.Fatalf("details len = %d, want 1", len(gotSt.Details()))
	}
}

func TestFromErrorPreservesWrappedGRPCStatus(t *testing.T) {
	wrapped := fmt.Errorf("reserve stock: %w", status.Error(codes.NotFound, "product not found"))
	got := FromError(wrapped)
	if status.Code(got) != codes.NotFound {
		t.Fatalf("code = %v, want %v (err=%v)", status.Code(got), codes.NotFound, got)
	}
}

func TestFromErrorHandlesCustomErrorAndContextErrors(t *testing.T) {
	t.Run("custom rpc error", func(t *testing.T) {
		got := FromError(New(BusinessError, "quota exceeded"))
		gotSt, ok := status.FromError(got)
		if !ok {
			t.Fatalf("expected gRPC status error, got %v", got)
		}
		if gotSt.Code() != codes.Code(BusinessError) {
			t.Fatalf("code = %v, want %v", gotSt.Code(), codes.Code(BusinessError))
		}
		if gotSt.Message() != "quota exceeded" {
			t.Fatalf("message = %q, want %q", gotSt.Message(), "quota exceeded")
		}
	})

	t.Run("context canceled", func(t *testing.T) {
		got := FromError(fmt.Errorf("downstream: %w", context.Canceled))
		if status.Code(got) != codes.Canceled {
			t.Fatalf("code = %v, want %v", status.Code(got), codes.Canceled)
		}
	})

	t.Run("context deadline exceeded", func(t *testing.T) {
		got := FromError(fmt.Errorf("downstream: %w", context.DeadlineExceeded))
		if status.Code(got) != codes.DeadlineExceeded {
			t.Fatalf("code = %v, want %v", status.Code(got), codes.DeadlineExceeded)
		}
	})

	t.Run("plain error becomes unknown", func(t *testing.T) {
		got := FromError(stderrors.New("boom"))
		if status.Code(got) != codes.Unknown {
			t.Fatalf("code = %v, want %v", status.Code(got), codes.Unknown)
		}
		if status.Convert(got).Message() != "boom" {
			t.Fatalf("message = %q, want %q", status.Convert(got).Message(), "boom")
		}
	})
}

func TestErrorHandlingInterceptorPreservesStatusCodes(t *testing.T) {
	interceptor := ErrorHandlingInterceptor()
	_, err := interceptor(context.Background(), nil, &grpc.UnaryServerInfo{FullMethod: "/test.Svc/Call"}, func(context.Context, any) (any, error) {
		return nil, status.Error(codes.FailedPrecondition, "insufficient product stock")
	})
	if status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("interceptor code = %v, want %v (err=%v)", status.Code(err), codes.FailedPrecondition, err)
	}
	if status.Convert(err).Message() != "insufficient product stock" {
		t.Fatalf("interceptor message = %q, want %q", status.Convert(err).Message(), "insufficient product stock")
	}
}
