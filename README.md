# GoAirix RPC (v1.0 GA)

基于 gRPC-Go 的轻量、可扩展、零注册中心强绑定微服务 RPC 框架。核心模块 `github.com/goairix/rpc` 仅依赖 gRPC、Protobuf、OpenTelemetry 与 Go 标准库，所有服务注册与发现后端均以独立 Go 子模块提供。

## 模块结构

| 模块路径 | 职责 |
|---|---|
| `github.com/goairix/rpc` | 统一 `Server`/`Client`、泛型服务注册、`naming` 抽象与通用连接级 Resolver、`weighted_round_robin`、熔断、重试（Jitter + Budget）、限流（令牌桶/方法级/并发数）、标准 `ErrorInfo` 错误体系、实例级 OTel 指标与 `slog` 日志中间件、gRPC Health |
| `github.com/goairix/rpc/naming/etcd` | etcd v3 注册（租约续期/恢复/自身 key watch）与发现（线性快照 + revision 连续 watch） |
| `github.com/goairix/rpc/naming/consul` | Consul 注册（TTL Check 心跳）与发现（Health Blocking Query 长轮询） |
| `github.com/goairix/rpc/naming/nacos` | Nacos v2 注册（临时实例心跳）与发现（Subscribe 推送 + 健康实例兜底） |
| `github.com/goairix/rpc/naming/k8s` | Kubernetes 只读发现（Watch `discovery.k8s.io/v1` `EndpointSlice`，最小 RBAC） |
| `github.com/goairix/rpc/naming/registry` | 可选适配器，桥接 `github.com/goairix/registry` |

> **文档导航**：
> - [架构与技术细节（docs/architecture.md）](docs/architecture.md) — 多模块拓扑、延迟发布与零停机 `Drain`/`Shutdown`、连接池与拦截器管线、加权负载均衡、容错治理与零分配性能工程
> - [开发与对接文档（docs/developer-guide.md）](docs/developer-guide.md) — 服务端/客户端生产模板、6 种后端对接配置、标准错误、自定义路由与上线 Checklist
> - [v0.3.x -> v1.0.0 迁移指南（MIGRATION.md）](MIGRATION.md)
> - 各后端子模块说明：[etcd](naming/etcd/README.md) · [consul](naming/consul/README.md) · [nacos](naming/nacos/README.md) · [k8s](naming/k8s/README.md) · [registry](naming/registry/README.md)

## 快速开始

### 服务端

```go
package main

import (
    "context"
    "log"
    "log/slog"
    "time"

    "github.com/goairix/rpc"
    "github.com/goairix/rpc/naming/etcd"
)

func main() {
    backend, err := etcd.New(etcd.Config{
        Endpoints: []string{"127.0.0.1:2379"},
        Namespace: "myapp",
    })
    if err != nil {
        log.Fatal(err)
    }
    defer backend.Close()

    srv, err := rpc.NewServer(
        rpc.WithAddress(":9000"),
        rpc.WithRegistry(backend),
        rpc.WithLogger(slog.Default()),
        rpc.WithSanitizeErrors(true),
        rpc.WithMaxInFlight(1000),
        rpc.WithShutdownDrainDelay(2*time.Second),
    )
    if err != nil {
        log.Fatal(err)
    }

    // 编译期类型安全注册（延迟至 ServeListener 绑定真实端口后发布）
    // _ = rpc.RegisterService[pb.UserServiceServer](srv, pb.RegisterUserServiceServer, &userSvc{},
    //     rpc.WithServiceName("user.UserService"),
    //     rpc.WithServiceVersion("v1.0.0"),
    //     rpc.WithServiceWeight(100),
    // )

    if err := srv.Serve(); err != nil {
        log.Fatal(err)
    }
    // K8s preStop 可先调用 srv.Drain(ctx) 提前摘流（不中断在途 RPC），
    // SIGTERM 时再调用 srv.Shutdown(ctx) 自动补足剩余传播静默窗口并优雅停服
    _ = context.Background()
}
```

### 客户端（服务发现 / K8s Headless DNS / 直连）

```go
cli, err := rpc.NewClient(
    rpc.WithInsecure(), // 生产环境请改用 rpc.WithTLS(creds)
    rpc.WithDiscovery(backend, naming.WithFilter(naming.FilterByEnv("prod"))),
    rpc.WithLB(rpc.WeightedRoundRobin),
    rpc.WithDefaultBreaker(breaker.WithFailureThreshold(5), breaker.WithTimeout(10*time.Second)),
    rpc.WithRetry(&retry.Policy{
        MaxAttempts: 3,
        Budget:      retry.NewBudget(10*time.Second, 10, 0.2),
    }),
    rpc.WithDefaultTimeout(5*time.Second),
)
if err != nil {
    log.Fatal(err)
}
defer cli.Close()

// 1. 服务发现连接（按服务名自动缓存、单飞建连、Shutdown 自愈、熔断隔离）
conn, err := cli.Conn("user.UserService")

// 2. 零依赖直连或 K8s Headless Service（dns:///）
k8sConn, err := cli.DialAddress("dns:///user-svc.prod.svc.cluster.local:9000")
```

### 标准错误体系（`ErrorInfo`）

```go
err := rpcErrors.NewBusiness(codes.FailedPrecondition, "INSUFFICIENT_BALANCE", "余额不足").
    WithDomain("order.service").
    WithMetadata(map[string]string{"account_id": "u123"})
```

- Wire 协议严格使用标准 gRPC `codes.Code`（`0..16`）并附着 `google.rpc.ErrorInfo`，完整兼容 Envoy/Istio 与跨语言客户端；
- 业务错误与调用方主动取消（`context.Canceled` / `codes.Canceled`）不触发熔断器。

## License

[MIT License](LICENSE)
