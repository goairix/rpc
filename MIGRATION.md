# GoAirix RPC v0.3.x -> v1.0.0 (GA) 迁移指南

`v1.0.0` 是 `github.com/goairix/rpc` 的首个 GA 正式版本，此后将遵循严格 SemVer 向后兼容承诺。

---

## 1. 模块拆分（Multi-Module）

主模块 `github.com/goairix/rpc` 已完全移除 etcd / zap / pkg/errors 等重型依赖。按需引入对应子模块：

```bash
go get github.com/goairix/rpc@v1.0.0
# 按需选择服务注册与发现后端
go get github.com/goairix/rpc/naming/etcd@v1.0.0
go get github.com/goairix/rpc/naming/consul@v1.0.0
go get github.com/goairix/rpc/naming/nacos@v1.0.0
go get github.com/goairix/rpc/naming/k8s@v1.0.0       # 只读 EndpointSlice 发现
go get github.com/goairix/rpc/naming/registry@v1.0.0  # goairix/registry 适配器
```

---

## 2. 服务端迁移

| v0.3.x | v1.0.0 (GA) |
|---|---|
| `rpc.NewServer(conf, reg, opts...)` / `rpc.NewLocalServer(conf, opts...)` | `rpc.NewServer(opts...)`（返回 `(Server, error)`，是否传 `WithRegistry` 决定是否注册） |
| `srv.RegisterService(impl, pb.RegisterXxxServer)`（反射 + `UnsafeServiceRegister`） | `rpc.RegisterService[pb.XxxServer](srv, pb.RegisterXxxServer, impl, rpc.WithServiceName("..."))`（编译期类型安全，延迟至 `ServeListener` 绑定端口后置 `SERVING` 并注册，失败自动回滚） |
| `rpc.Drain(ctx, srv)` / `rpc.Drainer` | 直接纳入 `Server` 接口：`srv.Drain(ctx)`（幂等摘流且 `Shutdown` 自动扣除已流逝的静默窗口） |
| `srv.Stop()` | 已移除，统一使用 `srv.Shutdown(ctx)` |
| `rpc.WithServerGrpcServerOption(...)` | `rpc.WithGRPCOptions(...)` |
| `rpc.WithServerLimiter(...)` | `rpc.WithLimiter(...)` / 新增 `rpc.WithMethodLimiter(...)` / `rpc.WithMaxInFlight(...)` |
| `config.ServerConfig` / `logger.Init()` / `metrics.SetMeter()` | 移除全局单例，改用 `rpc.WithAddress(...)`、`rpc.WithLogger(slog.Logger)`、`rpc.WithMetrics(rec)` |

**示例**：
```go
backend, err := etcd.New(etcd.Config{Endpoints: []string{"127.0.0.1:2379"}, Namespace: "myapp"})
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
if err := rpc.RegisterService[pb.UserServiceServer](
    srv, pb.RegisterUserServiceServer, &userHandler{},
    rpc.WithServiceName("user.UserService"),
    rpc.WithServiceVersion("v1.0.0"),
    rpc.WithServiceWeight(100),
); err != nil {
    log.Fatal(err)
}
```

---

## 3. 客户端迁移

| v0.3.x | v1.0.0 (GA) |
|---|---|
| `rpc.NewServiceDiscovery(builder)` + `rpc.NewClientPool(disc, ...)` | 合并为统一 `rpc.NewClient(opts...)`（内置连接池、单飞建连与 Shutdown 自愈） |
| 默认明文传输 | 必须显式指定 `rpc.WithTLS(creds)` 或 `rpc.WithInsecure()`（否则返回 `ErrNoTransportSecurity`） |
| `WithServiceDiscoveryBreaker(cb)`（所有服务共享同一实例） | `rpc.WithDefaultBreaker(opts...)` 或 `rpc.WithBreakerFactory(...)`（**按服务独立隔离熔断器**） |
| `WithServiceDiscoveryLB` / `WithServiceDiscoveryRetry` | `rpc.WithLB` / `rpc.WithRetry` / 新增 `rpc.WithDefaultTimeout` / `rpc.WithClientLogger` / `rpc.WithClientMetrics` |
| 固定地址或 K8s Headless Service | 直接调用 `client.DialAddress("dns:///svc.ns.svc.cluster.local:9000")` 或 `client.DialAddress("127.0.0.1:9000")` |

**示例**：
```go
cli, err := rpc.NewClient(
    rpc.WithInsecure(), // 生产环境请改用 rpc.WithTLS(creds)
    rpc.WithDiscovery(backend, naming.WithFilter(naming.FilterByEnv("prod"))),
    rpc.WithLB(rpc.WeightedRoundRobin),
    rpc.WithDefaultBreaker(breaker.WithFailureThreshold(5)),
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

conn, err := cli.Conn("user.UserService")
```

---

## 4. 错误体系迁移

- `v0.3.x` 将自定义码（`10000–19999`）塞入 gRPC `codes.Code`；
- `v1.0.0` 严格遵循 gRPC 规范，使用标准 `codes.Code`（`0..16`）+ `google.rpc.ErrorInfo` 携带业务 `Reason`、`Domain`、`Metadata`：

```go
// v0.3.x:
err := rpcErrors.New(11001, "余额不足")

// v1.0.0:
err := rpcErrors.NewBusiness(codes.FailedPrecondition, "INSUFFICIENT_BALANCE", "余额不足").
    WithDomain("order.service").
    WithMetadata(map[string]string{"account_id": "u123"})
```

- `rpcErrors.IsBusinessError(err)` 保持客户端/服务端一致判定，业务错误与 `context.Canceled` 均不触发熔断器。

---

## 5. `endpoint` 包升级

- 已移除弃用的 `endpoint.WithWeight` 与 `endpoint.GetWeightFromAddr`，请统一使用 `endpoint.WithEndpointWeight` 与 `endpoint.GetWeightFromEndpoint`。
- 通用 `naming` Resolver 现对所有注册中心后端统一透传完整实例元数据，自定义 Balancer/Picker 可通过 `endpoint.GetMetadataFromEndpoint(ep)`（与 `endpoint.WithEndpointMetadata`）安全读取 `Version`、`Env`、`Tags`、`Properties` 等字段（内置深拷贝与 `Attributes.Equal` 支持，防不可比较类型 panic）。
