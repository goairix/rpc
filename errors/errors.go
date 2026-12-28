package errors

import (
	"context"
	stderrors "errors"
	"fmt"
	"maps"

	"google.golang.org/genproto/googleapis/rpc/errdetails"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/protoadapt"
)

const (
	businessErrorClassKey   = "rpc.error_class"
	businessErrorClassValue = "business"
	errorInfoTypeURL        = "type.googleapis.com/google.rpc.ErrorInfo"
)

// Error 表示携带标准 gRPC 状态码与 ErrorInfo 元数据的结构化 RPC 错误。
type Error struct {
	Code     codes.Code
	Reason   string
	Domain   string
	Message  string
	Metadata map[string]string
	Business bool
	Details  []proto.Message
}

func (e *Error) Error() string {
	if e == nil {
		return ""
	}
	if e.Reason != "" {
		return fmt.Sprintf("rpc error: code = %s reason = %s message = %s", e.Code, e.Reason, e.Message)
	}
	return fmt.Sprintf("rpc error: code = %s message = %s", e.Code, e.Message)
}

func normalizeCode(code codes.Code) codes.Code {
	if code == codes.OK || code > codes.Unauthenticated {
		return codes.Unknown
	}
	return code
}

// New 创建系统级结构化 RPC 错误（使用标准 gRPC 状态码 0..16）。
func New(code codes.Code, reason, message string) *Error {
	return &Error{
		Code:    normalizeCode(code),
		Reason:  reason,
		Message: message,
	}
}

// NewBusiness 创建业务级结构化 RPC 错误。
// 业务错误在传输层使用标准 gRPC 状态码并附带 errdetails.ErrorInfo，
// 不触发熔断器，服务端日志按 Info 级别记录。
func NewBusiness(code codes.Code, reason, message string) *Error {
	return &Error{
		Code:     normalizeCode(code),
		Reason:   reason,
		Message:  message,
		Business: true,
	}
}

// WithDomain 返回附加错误域的副本。
func (e *Error) WithDomain(domain string) *Error {
	if e == nil {
		return nil
	}
	cp := e.clone()
	cp.Domain = domain
	return cp
}

// WithMetadata 返回合并扩展元数据的副本。
func (e *Error) WithMetadata(kv map[string]string) *Error {
	if e == nil {
		return nil
	}
	cp := e.clone()
	if len(kv) > 0 {
		if cp.Metadata == nil {
			cp.Metadata = make(map[string]string, len(kv))
		}
		maps.Copy(cp.Metadata, kv)
	}
	return cp
}

// WithDetails 返回附加 protobuf 错误详情的副本。
func (e *Error) WithDetails(details ...proto.Message) *Error {
	if e == nil {
		return nil
	}
	cp := e.clone()
	cp.Details = append(cp.Details, details...)
	return cp
}

func (e *Error) clone() *Error {
	cp := *e
	if e.Metadata != nil {
		cp.Metadata = maps.Clone(e.Metadata)
	}
	if len(e.Details) > 0 {
		cp.Details = append([]proto.Message(nil), e.Details...)
	}
	return &cp
}

// GRPCStatus 实现 gRPC status 接口，将 Error 序列化为标准状态码与 errdetails.ErrorInfo。
func (e *Error) GRPCStatus() *status.Status {
	if e == nil {
		return status.New(codes.OK, "")
	}
	st := status.New(normalizeCode(e.Code), e.Message)
	var details []protoadapt.MessageV1
	if e.Reason != "" || e.Domain != "" || len(e.Metadata) > 0 || e.Business {
		var meta map[string]string
		if len(e.Metadata) > 0 || e.Business {
			meta = make(map[string]string, len(e.Metadata)+1)
			maps.Copy(meta, e.Metadata)
			if e.Business {
				meta[businessErrorClassKey] = businessErrorClassValue
			} else {
				delete(meta, businessErrorClassKey)
			}
		}
		ei := &errdetails.ErrorInfo{
			Reason:   e.Reason,
			Domain:   e.Domain,
			Metadata: meta,
		}
		if msg := protoadapt.MessageV1Of(ei); msg != nil {
			details = append(details, msg)
		}
	}
	for _, d := range e.Details {
		if msg := protoadapt.MessageV1Of(d); msg != nil {
			details = append(details, msg)
		}
	}
	if len(details) > 0 {
		if withDetails, err := st.WithDetails(details...); err == nil {
			return withDetails
		}
	}
	return st
}

// IsBusinessError 判断错误是否为业务错误。
// 对非 ErrorInfo 的系统错误仅检查 TypeUrl，做到零 protobuf 解包与零分配。
func IsBusinessError(err error) bool {
	if err == nil {
		return false
	}
	if e, ok := err.(*Error); ok {
		return e != nil && e.Business
	}
	var e *Error
	if stderrors.As(err, &e) {
		return e != nil && e.Business
	}
	st := extractGRPCStatus(err)
	if st == nil {
		return false
	}
	sp := st.Proto()
	if sp == nil || len(sp.Details) == 0 {
		return false
	}
	for _, anyDetail := range sp.Details {
		if anyDetail.GetTypeUrl() != errorInfoTypeURL {
			continue
		}
		var ei errdetails.ErrorInfo
		if err := proto.Unmarshal(anyDetail.GetValue(), &ei); err != nil {
			continue
		}
		if ei.GetMetadata()[businessErrorClassKey] == businessErrorClassValue {
			return true
		}
	}
	return false
}

func extractGRPCStatus(err error) *status.Status {
	if st, ok := status.FromError(err); ok {
		return st
	}
	return nil
}

// FromError 将任意 Go 错误转换为标准 gRPC status 错误。
func FromError(err error) error {
	return fromError(err, false)
}

// FromErrorSanitized 将任意 Go 错误转换为标准 gRPC status 错误，并对未知内部错误脱敏。
func FromErrorSanitized(err error) error {
	return fromError(err, true)
}

func fromError(err error, sanitizeUnknown bool) error {
	if err == nil {
		return nil
	}

	var e *Error
	if stderrors.As(err, &e) && e != nil {
		return e.GRPCStatus().Err()
	}

	if st, ok := status.FromError(err); ok {
		if st.Code() == codes.OK {
			if sanitizeUnknown {
				return status.Error(codes.Unknown, "internal server error")
			}
			return status.Error(codes.Unknown, err.Error())
		}
		if sanitizeUnknown {
			// 若外层通过 fmt.Errorf 包装了内层 gRPC status 错误，优先返回内层 status 以避免泄露外层上下文
			var gs interface{ GRPCStatus() *status.Status }
			if stderrors.As(err, &gs) && gs != nil {
				if inner := gs.GRPCStatus(); inner != nil && inner.Code() != codes.OK {
					return inner.Err()
				}
			}
		}
		return st.Err()
	}

	if stderrors.Is(err, context.Canceled) {
		if sanitizeUnknown {
			return status.Error(codes.Canceled, context.Canceled.Error())
		}
		return status.Error(codes.Canceled, err.Error())
	}
	if stderrors.Is(err, context.DeadlineExceeded) {
		if sanitizeUnknown {
			return status.Error(codes.DeadlineExceeded, context.DeadlineExceeded.Error())
		}
		return status.Error(codes.DeadlineExceeded, err.Error())
	}

	if sanitizeUnknown {
		return status.Error(codes.Unknown, "internal server error")
	}
	return status.Error(codes.Unknown, err.Error())
}

// ToError 将 gRPC 错误还原为结构化 *Error；输入为 nil 返回 (nil, false)。
func ToError(err error) (*Error, bool) {
	if err == nil {
		return nil, false
	}

	var e *Error
	if stderrors.As(err, &e) {
		if e == nil {
			return nil, false
		}
		return e.clone(), true
	}

	st := extractGRPCStatus(err)
	if st == nil {
		return &Error{
			Code:    codes.Unknown,
			Message: err.Error(),
		}, false
	}

	res := &Error{
		Code:    normalizeCode(st.Code()),
		Message: st.Message(),
	}

	for _, detail := range st.Details() {
		switch d := detail.(type) {
		case *errdetails.ErrorInfo:
			res.Reason = d.GetReason()
			res.Domain = d.GetDomain()
			if len(d.GetMetadata()) > 0 {
				meta := maps.Clone(d.GetMetadata())
				if meta[businessErrorClassKey] == businessErrorClassValue {
					res.Business = true
					delete(meta, businessErrorClassKey)
				}
				if len(meta) > 0 {
					res.Metadata = meta
				}
			}
		case proto.Message:
			res.Details = append(res.Details, d)
		}
	}

	return res, true
}

// ErrorHandlingInterceptor 创建一元 RPC 错误标准化拦截器。
func ErrorHandlingInterceptor(sanitizeUnknown bool) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req interface{}, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (interface{}, error) {
		resp, err := handler(ctx, req)
		if err != nil {
			return nil, fromError(err, sanitizeUnknown)
		}
		return resp, nil
	}
}

// StreamErrorHandlingInterceptor 创建流式 RPC 错误标准化拦截器。
func StreamErrorHandlingInterceptor(sanitizeUnknown bool) grpc.StreamServerInterceptor {
	return func(srv interface{}, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		if err := handler(srv, ss); err != nil {
			return fromError(err, sanitizeUnknown)
		}
		return nil
	}
}
