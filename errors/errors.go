package errors

import (
	"context"
	"errors"
	"fmt"

	"google.golang.org/grpc"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

// ErrorCode 定义错误码类型
type ErrorCode int32

const (
	// 系统级错误码
	Unknown         ErrorCode = 10000
	Internal        ErrorCode = 10001
	InvalidArgument ErrorCode = 10002
	NotFound        ErrorCode = 10003
	Unauthorized    ErrorCode = 10004
	Timeout         ErrorCode = 10005

	// 业务级错误码 (11000-19999)
	BusinessError ErrorCode = 11000
)

// Error 定义错误结构
type Error struct {
	Code    ErrorCode
	Message string
	Details []proto.Message
}

func (e *Error) Error() string {
	return fmt.Sprintf("error: code = %d message = %s", e.Code, e.Message)
}

// New 创建新的错误
func New(code ErrorCode, message string) error {
	return &Error{
		Code:    code,
		Message: message,
		Details: make([]proto.Message, 0),
	}
}

// WithDetails 添加错误详情
func WithDetails(err error, details ...proto.Message) error {
	var e *Error
	if errors.As(err, &e) {
		e.Details = append(e.Details, details...)
		return e
	}
	return err
}

// IsBusinessError 零分配判断错误是否属于业务错误码范围 (11000-19999)。
func IsBusinessError(err error) bool {
	if err == nil {
		return false
	}
	var e *Error
	if errors.As(err, &e) {
		return e.Code >= 11000 && e.Code < 20000
	}
	if st, ok := status.FromError(err); ok {
		code := ErrorCode(st.Code())
		return code >= 11000 && code < 20000
	}
	var gs interface{ GRPCStatus() *status.Status }
	if errors.As(err, &gs) {
		if st := gs.GRPCStatus(); st != nil {
			code := ErrorCode(st.Code())
			return code >= 11000 && code < 20000
		}
	}
	return false
}

// FromError 从普通错误转换为 gRPC 错误
func FromError(err error) error {
	return fromError(err, false)
}

// FromErrorSanitized 从普通错误转换为 gRPC 错误，并对未知内部错误脱敏，避免泄露敏感信息。
func FromErrorSanitized(err error) error {
	return fromError(err, true)
}

func fromError(err error, sanitizeUnknown bool) error {
	if err == nil {
		return nil
	}

	var e *Error
	if errors.As(err, &e) {
		st := status.New(codes.Code(e.Code), e.Message)
		if len(e.Details) > 0 {
			details := make([]protoadapt.MessageV1, 0, len(e.Details))
			for _, d := range e.Details {
				if msg := protoadapt.MessageV1Of(d); msg != nil {
					details = append(details, msg)
				}
			}
			if std, err := st.WithDetails(details...); err == nil {
				return std.Err()
			}
		}
		return st.Err()
	}

	if st, ok := status.FromError(err); ok {
		return st.Err()
	}

	var gs interface{ GRPCStatus() *status.Status }
	if errors.As(err, &gs) {
		if st := gs.GRPCStatus(); st != nil && st.Code() != codes.OK {
			return st.Err()
		}
	}

	if errors.Is(err, context.Canceled) {
		return status.Error(codes.Canceled, err.Error())
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return status.Error(codes.DeadlineExceeded, err.Error())
	}

	if sanitizeUnknown {
		return status.Error(codes.Unknown, "internal server error")
	}
	return status.Error(codes.Unknown, err.Error())
}

// ToError 从 gRPC 错误转换为普通错误
func ToError(err error) error {
	if err == nil {
		return nil
	}

	st, ok := status.FromError(err)
	if !ok {
		return New(Unknown, err.Error())
	}

	e := &Error{
		Code:    ErrorCode(st.Code()),
		Message: st.Message(),
		Details: make([]proto.Message, 0, len(st.Details())),
	}

	for _, detail := range st.Details() {
		if msg, ok := detail.(proto.Message); ok {
			e.Details = append(e.Details, msg)
		}
	}

	return e
}

// ErrorHandlingInterceptor 创建一元 RPC 错误标准化拦截器。
func ErrorHandlingInterceptor() grpc.UnaryServerInterceptor {
	return ErrorHandlingInterceptorWithSanitize(false)
}

// ErrorHandlingInterceptorWithSanitize 创建可选脱敏的一元 RPC 错误标准化拦截器。
func ErrorHandlingInterceptorWithSanitize(sanitizeUnknown bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		resp, err := handler(ctx, req)
		if err != nil {
			// 确保返回标准化的错误
			return nil, fromError(err, sanitizeUnknown)
		}
		return resp, nil
	}
}

// StreamErrorHandlingInterceptor 创建流式 RPC 错误标准化拦截器。
func StreamErrorHandlingInterceptor() grpc.StreamServerInterceptor {
	return StreamErrorHandlingInterceptorWithSanitize(false)
}

// StreamErrorHandlingInterceptorWithSanitize 创建可选脱敏的流式 RPC 错误标准化拦截器。
func StreamErrorHandlingInterceptorWithSanitize(sanitizeUnknown bool) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		err := handler(srv, ss)
		if err != nil {
			return fromError(err, sanitizeUnknown)
		}
		return nil
	}
}
