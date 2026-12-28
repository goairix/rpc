package health

import (
	"context"
	"sync"

	grpcHealth "google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
)

// Server 封装官方 gRPC Health 服务，支持 Check/Watch 与停机状态切换。
type Server struct {
	grpc_health_v1.UnimplementedHealthServer
	initOnce sync.Once
	inner    *grpcHealth.Server
}

// NewServer 创建健康检查服务实例，默认将根服务状态置为 SERVING。
func NewServer() *Server {
	s := &Server{}
	s.ensureInit()
	return s
}

func (h *Server) ensureInit() *grpcHealth.Server {
	h.initOnce.Do(func() {
		h.inner = grpcHealth.NewServer()
		h.inner.SetServingStatus("", grpc_health_v1.HealthCheckResponse_SERVING)
	})
	return h.inner
}

func (h *Server) Check(ctx context.Context, req *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return h.ensureInit().Check(ctx, req)
}

func (h *Server) List(ctx context.Context, req *grpc_health_v1.HealthListRequest) (*grpc_health_v1.HealthListResponse, error) {
	return h.ensureInit().List(ctx, req)
}

func (h *Server) Watch(req *grpc_health_v1.HealthCheckRequest, stream grpc_health_v1.Health_WatchServer) error {
	return h.ensureInit().Watch(req, stream)
}

// SetServingStatus 更新指定服务的健康状态。
func (h *Server) SetServingStatus(service string, status grpc_health_v1.HealthCheckResponse_ServingStatus) {
	h.ensureInit().SetServingStatus(service, status)
}

// Shutdown 将所有健康状态切换为 NOT_SERVING，并通知所有 Watch 订阅方。
func (h *Server) Shutdown() {
	h.ensureInit().Shutdown()
}

// Resume 恢复之前被 Shutdown 暂停的服务状态。
func (h *Server) Resume() {
	h.ensureInit().Resume()
}
