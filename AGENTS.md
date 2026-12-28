# AGENTS.md

本文件适用于整个仓库，供在本项目中工作的 AI 编码代理使用。除非用户明确撤销，禁止使用 Git worktree。

## 项目定位（v1.0 GA Multi-Module）

`github.com/goairix/rpc` 是基于 gRPC-Go 的多模块微服务框架，要求 Go 1.25+：

- **根模块 `github.com/goairix/rpc`**：零注册中心 SDK 依赖、零 `zap`、零 `pkg/errors`。包含统一 `Server`/`Client`、泛型 `RegisterService[T]`、`naming` 核心抽象与通用连接级 `NewResolverBuilder`、`naming/static`、`balancer`（`weighted_round_robin`）、`endpoint`、`breaker`、`retry`（含 `Budget`）、`limiter`（令牌桶/方法级/并发数）、`errors`（标准 `codes.Code` + `errdetails.ErrorInfo`）、`metrics`（实例级 `Recorder`）、`middleware`（`*slog.Logger` + OTel trace_id + 客户端/服务端拦截器）、`health`。
- **独立子模块**（每个目录下拥有独立 `go.mod`，严禁提交相对路径 `replace => ../..`）：
  - `naming/etcd`：`github.com/goairix/rpc/naming/etcd`（注册 + 发现，保留 `/<namespace>/<serviceName>/<instanceID>` 与 `ServiceMetadata` JSON 兼容）
  - `naming/consul`：`github.com/goairix/rpc/naming/consul`（TTL Check 注册 + Blocking Query 发现）
  - `naming/nacos`：`github.com/goairix/rpc/naming/nacos`（临时实例注册 + Subscribe 推送发现）
  - `naming/k8s`：`github.com/goairix/rpc/naming/k8s`（只读 `EndpointSlice` Watch 发现，仅需 `endpointslices` get/list/watch RBAC）
  - `naming/registry`：`github.com/goairix/rpc/naming/registry`（`github.com/goairix/registry` 适配器，要求 Go 1.26.11+）

## 核心架构约束

1. **依赖隔离**：根模块 `go.mod` 不得引入 `etcd`、`consul`、`nacos`、`k8s.io/client-go`、`go.uber.org/zap`、`github.com/pkg/errors` 或 `github.com/goairix/registry`。
2. **连接级 Resolver**：严禁调用进程全局 `google.golang.org/grpc/resolver.Register`；所有发现 resolver 通过 `grpc.WithResolvers(...)` 连接级绑定。
3. **Watcher 原子初始快照**：所有 `naming.Discovery.Watch(ctx, serviceName)` 必须在内部原子完成初始同步（如 etcd `Get(R)->Watch(R+1)`、Consul 初始查询取 `WaitIndex`、K8s `List(RV)->Watch(RV)`），并将初始快照作为首次 `Watcher.Next(ctx)` 返回值。
4. **服务端延迟发布与零停机摘流**：`RegisterService[T]` 仅绑定 handler 与元数据，真正健康状态（`SERVING`）与 `Registrar.Register` 延迟至 `ServeListener(lis)` 拿到真实绑定地址后执行，部分失败自动回滚；`Drain(ctx)` 幂等标记健康检查 `NOT_SERVING` 并注销注册中心而不中断在途 RPC；`Shutdown(ctx)` 先等待注册中心摘除完成，再扣除 `Drain` 已流逝时间补足剩余静默窗口后调用 `GracefulStop` / 超时 `Stop`。
5. **客户端显式传输安全、元数据透传与熔断隔离**：`NewClient` 必须显式传入 `WithTLS` 或 `WithInsecure`；通用 `naming` Resolver 统一透传 `endpoint.Metadata`（含 `Properties`）与权重，供自定义 Balancer/Picker 读取；`WithDefaultBreaker` 为每个服务名创建独立熔断器；`ClientTimeout` 仅作用于 Unary RPC；`breaker.DefaultIsFailure` 排除业务错误与 `context.Canceled`/`codes.Canceled`。
6. **标准错误码**：Wire 协议严格使用标准 gRPC `codes.Code`（`0..16`）+ `errdetails.ErrorInfo`，不得塞入非标准自定义 `codes.Code`。
7. **热路径零分配**：`weightedPicker.Pick`、`breaker.Execute`、`middleware.Chain`、`middleware.StreamChain`、`metrics.Recorder.Record*Request` 必须维持 `0 allocs/op`。
8. **etcd 生命周期约束**：单 client 复用、同 serviceName 幂等注册、租约恢复保持稳定 `ID`/`RegisterTime`/key、部分失败撤销租约、自身 key watch 仅启动一次且支持 compaction 线性重同步、回调深拷贝且允许重入 `Deregister`。

## 验证命令

根模块独立验证：

```bash
GOWORK=off go vet ./...
GOWORK=off go build ./...
GOWORK=off go test -race -count=1 ./...
GOWORK=off go test ./balancer ./breaker ./middleware ./metrics -run '^$' -bench . -benchmem -count=3
```

多模块全量验证（本地联调时使用临时 `go.work` 指向 `.` 和各 `naming/*`）：

```bash
bash .github/scripts/release_test.sh
```

真实 etcd 集成测试：

```bash
ETCD_INTEGRATION_ENDPOINT=127.0.0.1:2379 \
  go test -race ./naming/etcd -run '^TestEtcdBackendLifecycleIntegration$' -count=1 -v
```

## 发布流程（Multi-Module）

1. 先发布根模块 tag：`v1.0.0`（触发 `.github/workflows/release.yml` 发布与 proxy 预热）；
2. 待 `proxy.golang.org` 索引 `github.com/goairix/rpc@v1.0.0` 后，更新各 `naming/*/go.mod` 中 `github.com/goairix/rpc v1.0.0`；
3. 分别打子模块 tag：`naming/etcd/v1.0.0`、`naming/consul/v1.0.0`、`naming/nacos/v1.0.0`、`naming/k8s/v1.0.0`、`naming/registry/v1.0.0`。

## Git 约定

- 禁止创建或使用 worktree；
- 不要改写历史设计文档（`docs/superpowers/` 下早于本次的文档）；
- 未经用户明确要求，不要 push、合并或打 tag。
