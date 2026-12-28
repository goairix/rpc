package health

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestHealthServerLifecycle(t *testing.T) {
	srv := NewServer()
	ctx := context.Background()

	// 根服务默认应为 SERVING
	resp, err := srv.Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("default Check() = %v, %v; want SERVING", resp, err)
	}

	// 未登记的服务返回 NotFound
	if _, err := srv.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "unknown.Svc"}); status.Code(err) != codes.NotFound {
		t.Fatalf("unknown Check() err = %v, want NotFound", err)
	}

	// 设置服务状态并验证 Check / List
	srv.SetServingStatus("orders.Svc", grpc_health_v1.HealthCheckResponse_SERVING)
	resp, err = srv.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "orders.Svc"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("orders.Svc Check() = %v, %v; want SERVING", resp, err)
	}

	listResp, err := srv.List(ctx, &grpc_health_v1.HealthListRequest{})
	if err != nil {
		t.Fatalf("List() failed: %v", err)
	}
	if listResp.GetStatuses()["orders.Svc"].GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("List() statuses = %+v", listResp.GetStatuses())
	}

	// Shutdown 全部切换为 NOT_SERVING，Resume 恢复
	srv.Shutdown()
	resp, err = srv.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "orders.Svc"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_NOT_SERVING {
		t.Fatalf("post-Shutdown Check() = %v, %v; want NOT_SERVING", resp, err)
	}

	srv.Resume()
	resp, err = srv.Check(ctx, &grpc_health_v1.HealthCheckRequest{Service: "orders.Svc"})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("post-Resume Check() = %v, %v; want SERVING", resp, err)
	}
}
