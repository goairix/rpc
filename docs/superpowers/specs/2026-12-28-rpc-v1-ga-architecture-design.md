# GoAirix RPC v1.0 (GA) 架构设计规范

**日期**：2026-12-28  
**目标版本**：`v1.0.0`（GA，此后遵循严格 SemVer 向后兼容承诺）  
**状态**：已复审定稿（准备在 `feat/v1-ga` 分支实施）

---

## 1. 目标与范围

将 `github.com/goairix/rpc` 从 `v0.3.x` 演进为面向生产环境、可独立开源发布的 **GA v1.0** gRPC 微服务框架。利用 GA 前最后一次破坏性变更窗口，一次性解决模块依赖膨胀、注册发现割裂、全局单例污染、非标准错误码与客户端治理隔离问题。

### 核心决策（已确认）

1. **Multi-Module 独立子模块架构**：主模块 `github.com/goairix/rpc` 零注册中心 SDK 依赖；所有注册/发现后端均作为独立 Go 子模块（独立 `go.mod`）放在 `naming/` 目录下，并额外提供可选 `naming/registry` 适配器桥接 `github.com/goairix/registry`。
2. **多后端矩阵**：
   - `naming/etcd`：注册 + 发现（保留既有 key 协议 `/<namespace>/<serviceName>/<instanceID>` 与 JSON 元数据兼容）。
   - `naming/consul`：注册（TTL Check 心跳）+ 发现（Health Blocking Query 长轮询）。
   - `naming/nacos`：注册（临时实例心跳）+ 发现（Subscribe 推送 + `SelectInstances` 全量兜底）。
   - `naming/k8s`：**只读发现**（Watch `discovery.k8s.io/v1` `EndpointSlice`，解析 Pod 注解权重与标签，不实现 `Registrar`）；同时核心 `rpc.Client` 原生支持 `dns:///`（零依赖对接 K8s Headless Service）与直连地址。
   - `naming/registry`：可选适配器子模块，将 `github.com/goairix/registry` 适配为 `rpc/naming.Registrar` 与 `rpc/naming.Discovery`。
3. **完整 GA v1.0 架构重构**：统一 `Server` / `Client` API、泛型服务注册、标准 gRPC `codes.Code` + `errdetails.ErrorInfo` 错误体系、实例级依赖注入（消除全局 `logger` / `metrics` 单例）、按服务隔离熔断器、Retry Budget、客户端可观测性及多模块 CI/Release 工程化。

---

## 2. 全局约束（Global Constraints）

- **Go 版本**：主模块与所有子模块统一要求 Go `1.25.0+`。
- **依赖边界**：
  - 主模块 `github.com/goairix/rpc` **不得**直接或间接引入 `etcd`、`consul`、`nacos`、`k8s.io/client-go`、`go.uber.org/zap`、`github.com/pkg/errors` 或 `github.com/goairix/registry`。
  - 严禁向任何 `naming/*/go.mod` 提交指向 `../..` 的本地相对 `replace` 指令；本地开发与 CI 联调通过 `go.work` 解析，正式发版采用两阶段顺序（先发根模块 `v1.0.0`，再升子模块依赖并打 `naming/<backend>/v1.0.0`）。
  - 日志采用 Go 标准库 `*slog.Logger`（默认丢弃/注入优先，调用方可通过 `slog.Handler` 零成本对接 `zap` 等第三方日志库），并在存在有效 OTel Span 时自动附加 `trace_id`/`span_id`。
  - 禁止在任何包中调用进程全局 `grpc/resolver.Register`；所有 resolver 必须通过 `grpc.WithResolvers(...)` 进行连接级绑定。
- **兼容性边界**：
  - `naming/etcd` 保持现有 etcd key 格式 `/<namespace>/<serviceName>/<instanceID>` 与 `ServiceMetadata` JSON 字段名不变，保证与外部管理端/运维工具平滑互通。
  - `balancer` 保持负载策略名 `pick_first`、`round_robin`、`weighted_round_robin` 稳定。
  - 所有公开构造器失败必须显式返回 `error`，不得吞错延迟到后续调用才失败。
- **并发与性能底线**：
  - 所有并发生命周期（Watch、心跳、健康检查、连接池、优雅停机）必须由明确 `context.Context` 持有并无 goroutine/timer 泄漏，全量通过 `go test -race ./...`。
  - 热路径（`weightedPicker.Pick`、`breaker.Execute`、`middleware.Chain`、`middleware.StreamChain`、`metrics.Recorder.Record`）保持 **0 allocs/op**。
- **Git 约束**：严禁使用 Git worktree；历史设计文档保持只读。

---

## 3. 多模块目录布局

```text
rpc/
├── go.mod                              # github.com/goairix/rpc
├── server.go                           # 统一 Server + RegisterService[T] + ServerOption
├── client.go                           # 统一 Client（连接池 + 发现/DNS/直连 + 按服务隔离治理）
├── options.go                          # 共享负载均衡策略常量与 serviceName 校验
├── naming/                             # 零外部依赖：核心注册/发现模型 + 通用 gRPC Resolver
│   ├── naming.go                       # Instance, Status, Registrar, Discovery, Watcher, InstanceFilter
│   ├── resolver.go                     # NewResolverBuilder(Discovery, ...ResolverOption)
│   ├── static/                         # 内置零依赖内存/静态 Discovery（测试与固定列表）
│   │   └── static.go
│   ├── etcd/                           # 独立子模块 github.com/goairix/rpc/naming/etcd
│   │   ├── go.mod
│   │   ├── backend.go
│   │   ├── registration.go
│   │   └── discovery.go
│   ├── consul/                         # 独立子模块 github.com/goairix/rpc/naming/consul
│   │   ├── go.mod
│   │   ├── backend.go
│   │   ├── registration.go
│   │   └── discovery.go
│   ├── nacos/                          # 独立子模块 github.com/goairix/rpc/naming/nacos
│   │   ├── go.mod
│   │   ├── backend.go
│   │   ├── registration.go
│   │   └── discovery.go
│   ├── k8s/                            # 独立子模块 github.com/goairix/rpc/naming/k8s（只读 Discovery）
│   │   ├── go.mod
│   │   └── discovery.go
│   └── registry/                       # 独立子模块 github.com/goairix/rpc/naming/registry（goairix/registry 适配器）
│       ├── go.mod
│       └── adapter.go
├── balancer/                           # weighted_round_robin（endpointsharding + pickfirst）
├── endpoint/                           # WithEndpointWeight / GetWeightFromEndpoint（移除旧 Addr API）
├── errors/                             # 标准 codes.Code + errdetails.ErrorInfo
├── breaker/                            # 单调时钟三态熔断器 + Factory
├── retry/                              # Jitter + RetryBudget + 幂等/条件判断 + ErrCircuitOpen 短路
├── limiter/                            # TokenBucket + PerMethod + Concurrency 限流（Unary & Stream）
├── middleware/                         # Server & Client 的 Unary/Stream 拦截器链（Recovery/Logging/Metrics/Timeout）
├── metrics/                            # 实例级 Recorder + 有界基数保护
├── health/                             # gRPC Health 封装（Check/List/Watch/Shutdown/Resume）
├── .github/workflows/ci.yml            # 多模块矩阵 CI（vet/test/race/govulncheck）
├── .github/workflows/release.yml       # 支持 root v* 与子模块 naming/*/v* 发布
├── .github/scripts/release.sh          # 支持多模块 tag 解析与 proxy 预热
└── MIGRATION.md                        # v0.3.x -> v1.0.0 迁移指南
```

---

## 4. 核心包设计与 API 契约

### 4.1 `naming` 核心抽象与通用 Resolver

```go
package naming

type Status string

const (
    StatusUp       Status = "up"
    StatusDown     Status = "down"
    StatusStarting Status = "starting"
    StatusStopping Status = "stopping"
)

type Instance struct {
    ID           string            `json:"instance_id"`
    ServiceName  string            `json:"service_name"`
    Address      string            `json:"address"`
    Version      string            `json:"version,omitempty"`
    Env          string            `json:"env,omitempty"`
    Weight       int               `json:"weight,omitempty"`
    Status       Status            `json:"status"`
    Tags         []string          `json:"tags,omitempty"`
    Metadata     map[string]string `json:"properties,omitempty"`
    RegisterTime int64             `json:"register_time,omitempty"`
}

func (i Instance) Clone() Instance

// InstanceFilter 返回 true 表示实例参与客户端负载均衡（用于环境隔离/灰度/标签路由）。
type InstanceFilter func(Instance) bool

// Registration 表示单次服务发布的生命周期句柄。
type Registration interface {
    Instance() Instance
    Update(ctx context.Context, inst Instance) error
    Deregister(ctx context.Context) error
}

// Registrar 服务端注册接口。
type Registrar interface {
    Register(ctx context.Context, inst Instance, opts ...RegisterOption) (Registration, error)
    Close() error
}

// Watcher 订阅单个服务的完整实例快照流。
// 约定：Discovery.Watch 内部必须原子获取初始快照（如 etcd Get(R)->Watch(R+1)、
// Consul 首次查询获取 WaitIndex、K8s List(RV)->Watch(RV)），并将该初始快照作为
// 第一次 Next(ctx) 的返回值，以彻底消除 Get 与 Watch 之间的事件丢失窗口。
type Watcher interface {
    Next(ctx context.Context) ([]Instance, error) // 返回当前全量实例快照，ctx 取消或关闭时返回错误
    Close() error
}

// Discovery 客户端服务发现接口。
type Discovery interface {
    GetInstances(ctx context.Context, serviceName string) ([]Instance, error)
    Watch(ctx context.Context, serviceName string) (Watcher, error)
    Close() error
}
```

**通用 gRPC Resolver（`naming/resolver.go`）**：
- `NewResolverBuilder(d Discovery, opts ...ResolverOption) (resolver.Builder, error)`
- 支持 `WithScheme(scheme string)`（默认 `"goairix"`）、`WithFilter(filters ...InstanceFilter)`、`WithResyncInterval(d time.Duration)`（默认 2h）、`WithLogger(l *slog.Logger)`。
- 统一在通用层完成：
  1. 直接调用 `Discovery.Watch`（由首次 `Next` 原子交付初始快照）+ 指数退避重连 + 可选定时全量兜底；
  2. 只保留 `Status == StatusUp` 且通过全部 `InstanceFilter` 的实例；
  3. 按 `Address` 去重（同地址多实例滚动重启时优先保留 `RegisterTime` 最新且 `ID` 字典序较大者），按 `Address` 字典序排序；
  4. 写入 `endpoint.WithEndpointWeight`，空集发送显式非 `nil` 的 `[]resolver.Endpoint{}`；
  5. 绝不调用全局 `resolver.Register`。

### 4.2 `errors` 标准错误体系

```go
package errors

type Error struct {
    Code     codes.Code        // 严格使用 gRPC 标准状态码 (0..16)
    Reason   string            // 稳定业务/系统错误标识，如 "INSUFFICIENT_BALANCE" / "USER_NOT_FOUND"
    Domain   string            // 可选错误域，如 "order.service"
    Message  string            // 面向调用方的错误说明
    Metadata map[string]string // 结构化扩展信息
    Business bool              // 业务错误标记：不触发熔断、服务端日志记 Info
    Details  []proto.Message   // 额外 protobuf Details
}

func New(code codes.Code, reason, message string) *Error
func NewBusiness(code codes.Code, reason, message string) *Error
func (e *Error) WithDomain(domain string) *Error
func (e *Error) WithMetadata(kv map[string]string) *Error
func (e *Error) WithDetails(details ...proto.Message) *Error

func FromError(err error) error
func FromErrorSanitized(err error) error
func ToError(err error) (*Error, bool)
func IsBusinessError(err error) bool
```

- Wire 协议：`status.New(e.Code, e.Message)` + `&errdetails.ErrorInfo{Reason: e.Reason, Domain: e.Domain, Metadata: meta}`，业务错误自动写入 `meta["rpc.error_class"] = "business"`。
- 性能要求：`IsBusinessError(err)` 在解析 `*status.Status` 时直接检查 `st.Proto().GetDetails()` 中的 `TypeUrl == "type.googleapis.com/google.rpc.ErrorInfo"`，非 `ErrorInfo` 系统错误 **0 解包、0 分配** 直接返回 `false`；同时 `breaker.DefaultIsFailure` 排除业务错误与调用方主动取消（`context.Canceled` / `codes.Canceled`），防止上游取消误熔断健康服务。
- 跨语言、Envoy、Istio、OTel 完全原生兼容；服务端指标仅使用标准 `codes.Code` 或 `"BUSINESS_ERROR"`，杜绝基数爆炸。

### 4.3 `metrics`、`limiter`、`retry`、`middleware`

- **`metrics.Recorder`**（实例级，移除必须初始化全局单例的限制）：
  - `NewRecorder(meter metric.Meter, namespace string) (*Recorder, error)`
  - 同时支持服务端（`rpc_server_requests_total` / `rpc_server_request_duration_seconds`）和客户端（`rpc_client_requests_total` / `rpc_client_request_duration_seconds`）指标；保留有界缓存（1024）与 `_other` 溢出标签防基数爆炸。
- **`limiter`**：
  - 保留 `TokenBucketLimiter`（`Allow()` / `Wait(ctx)`）；
  - 新增 `MethodLimiter`（按 `FullMethod` 配置独立速率，未匹配方法回退默认限流器）；
  - 新增 `ConcurrencyLimiter`（最大在途并发请求数限制，超限立刻返回 `ResourceExhausted`，防慢请求堆积 OOM）；
  - 所有服务端限流拦截器默认放行 `/grpc.health.v1.Health/`。
- **`retry`**：
  - 保留 Jitter、参数边界保护、`ErrCircuitOpen` 短路与安全默认可重试码（`Unavailable` / `ResourceExhausted`）；
  - 新增 **`Budget`**（滑动窗口重试预算：如每秒保底 10 次 + 允许重试比例 ≤ 20%，防止级联重试风暴）；
  - 新增 `ShouldRetry func(method string, err error) bool` 可选判定（支持按方法幂等性精细控制重试）。
- **`middleware`**：
  - 全部接收实例级 `*slog.Logger` 与 `*metrics.Recorder`（`nil` 时安全零开销透传）；日志中间件自动检测 `trace.SpanContextFromContext(ctx)`，有效时附加 `trace_id`/`span_id`；
  - 补齐**客户端** `ClientLogging`、`StreamClientLogging`、`ClientMetrics`、`StreamClientMetrics` 以及 **仅作用于 Unary 的** `ClientTimeout(defaultTimeout)`（仅当 `ctx` 未设 deadline 时注入默认超时，不干扰长连接 Stream RPC）；
  - `Chain` 与 `StreamChain` 均维持 `sync.Pool` 0 alloc/op。

### 4.4 统一 `Server` 与泛型注册

```go
type Server interface {
    Serve() error
    ServeListener(net.Listener) error
    Shutdown(ctx context.Context) error
    GRPCServer() *grpc.Server
}

// NewServer 创建服务端（无 WithRegistry 时即等价于原 LocalServer）。
func NewServer(opts ...ServerOption) (*ServerImpl, error) // 或返回 (Server, error)

// RegisterService 编译期类型安全注册，彻底移除反射和 UnsafeServiceRegister 样板。
func RegisterService[T any](
    s Server,
    registerFn func(grpc.ServiceRegistrar, T),
    impl T,
    opts ...ServiceOption,
) error
```

- `ServerOption`：`WithAddress(addr)`、`WithAdvertiseAddress(addr)`、`WithRegistry(r naming.Registrar)`、`WithLogger(l *slog.Logger)`、`WithMetrics(rec *metrics.Recorder)`、`WithLimiter(l)`、`WithMethodLimiter(ml)`、`WithMaxInFlight(n)`、`WithTLS(creds)`、`WithLimits(maxRecv, maxSend, maxStreams)`、`WithKeepalive(ep, sp)`、`WithReflection(enabled)`、`WithSanitizeErrors(enabled)`、`WithShutdownDrainDelay(d)`、`WithOnStatusChange(cb)`、`WithGRPCOptions(opts...)`。
- `ServiceOption`：`WithServiceName(name)`、`WithServiceVersion(v)`、`WithServiceEnv(env)`、`WithServiceWeight(w)`、`WithServiceTags(tags...)`、`WithServiceMetadata(kv)`。
- 注册时机与优雅停机流程：
  - `RegisterService[T]` 绑定 gRPC handler 并登记服务元数据；**真正的 `Registrar.Register` 延迟到 `ServeListener(lis)` 拿到实际监听地址（自动支持 `:0` 动态端口与 `AdvertiseAddress`）之后执行**（若服务已在运行中则立即发布），彻底消除启动竞态。
  - `Shutdown(ctx)`：`health.Shutdown()`（立刻切 `NOT_SERVING`）-> 并行 `Deregister` 所有服务（取消续期并撤销租约）-> 可选 `shutdownDrainDelay`（响应 `ctx.Done()`）-> `grpcServer.GracefulStop()` -> 超时后 `grpcServer.Stop()`。

### 4.5 统一 `Client`（连接池 + 发现/DNS/直连 + 按服务隔离治理）

```go
type Client interface {
    // Conn 获取目标服务的复用连接（自动缓存、单飞建连、Shutdown 自愈）。
    Conn(serviceName string, opts ...DialOption) (*grpc.ClientConn, error)
    // DialAddress 连接固定地址或标准 gRPC target（如 "dns:///svc.ns.svc.cluster.local:9000" 或 "127.0.0.1:9000"）。
    DialAddress(target string, opts ...DialOption) (*grpc.ClientConn, error)
    Remove(serviceName string) error
    Close() error
}

func NewClient(opts ...ClientOption) (Client, error)
```

- `ClientOption`：
  - `WithDiscovery(d naming.Discovery, resolverOpts ...naming.ResolverOption)`
  - `WithResolverBuilder(b resolver.Builder)`（支持自定义或 `naming/registry` 传入）
  - `WithLB(lb LoadBalancer)`（`RoundRobin` / `PickFirst` / `WeightedRoundRobin`）
  - `WithTLS(creds credentials.TransportCredentials)`（严格模式，`nil` 返回 `ErrNilTransportCredentials`） / `WithInsecure()`（显式声明明文传输）；**两者必须二选一**，若未设置任何传输安全选项，`NewClient` 返回明确错误 `ErrNoTransportSecurity`（与 gRPC-Go v1.63+ 保持一致，杜绝静默降级明文）。
  - `WithBreaker(factory func(serviceName string) breaker.CircuitBreaker)` 或 `WithDefaultBreaker(opts ...breaker.Option)` —— **每个 `serviceName` 自动独立创建熔断器实例，彻底杜绝服务间串扰！**
  - `WithRetry(policy *retry.Policy)`
  - `WithDefaultTimeout(d time.Duration)`
  - `WithClientLogger(l *slog.Logger)`、`WithClientMetrics(rec *metrics.Recorder)`
  - `WithKeepalive(...)`、`WithGRPCDialOptions(...)`。
- 拦截器顺序：`ClientLogging` -> `ClientMetrics` -> `ClientTimeout` -> `Retry` -> `Breaker`（按服务独立实例）。

---

## 5. 各子模块后端规范

### 5.1 `naming/etcd`（`github.com/goairix/rpc/naming/etcd`）
- `New(cfg Config) (*Backend, error)`：`Config{Endpoints, Namespace, DialTimeout, LeaseTTL, Username, Password, TLS, Logger}`。
- 同时实现 `naming.Registrar` 和 `naming.Discovery`。
- 保持 `/<namespace>/<serviceName>/<instanceID>` 与 `ServiceMetadata` JSON 协议兼容；保留幂等注册、稳定 `InstanceID`/`RegisterTime`、租约丢失恢复、自身 key watch 与 compaction 重同步、多节点探活与 `Close()` 幂等清理。

### 5.2 `naming/consul`（`github.com/goairix/rpc/naming/consul`）
- `New(cfg Config) (*Backend, error)`：`Config{Address, Scheme, Datacenter, Token, Namespace, TLS, TTL, PassingOnly, WaitTime, Logger}`。
- `Registrar`：`Agent().ServiceRegister` 注册带 TTL Check（或可选 gRPC Health Check）的实例，后台 goroutine 以 `TTL/2` 间隔调用 `UpdateTTL` 续期，`Deregister` 停止续期并调用 `ServiceDeregister`。
- `Discovery`：`Health().Service(serviceName, tag, passingOnly, &api.QueryOptions{WaitIndex, WaitTime})` 阻塞查询（Blocking Query）推送全量快照；从 `Weights.Passing` 或 `Service.Meta["weight"]` 读取权重。
- 单测使用本地 `httptest.NewServer` 模拟 Consul HTTP API，支持 `-race` 零外部依赖全覆盖。

### 5.3 `naming/nacos`（`github.com/goairix/rpc/naming/nacos`）
- `New(cfg Config) (*Backend, error)`：`Config{ServerConfigs, NamespaceID, GroupName, ClusterName, Username, Password, AccessKey, SecretKey, TimeoutMs, LogDir, CacheDir, LogLevel, Logger}`。
- 默认把 `NotLoadCacheAtStart: true` 且若未指定 `LogDir`/`CacheDir` 自动使用隔离临时目录，避免污染业务工作目录。
- `Registrar`：`RegisterInstance`（`Ephemeral: true`, `Enable: true`, `Healthy: true`）与 `DeregisterInstance`；支持通过接口抽象 `namingClient` 便于 fake 单元测试。
- `Discovery`：`SelectInstances(HealthyOnly: true)` 初始快照 + `Subscribe` 推送更新 + 取消时 `Unsubscribe`。

### 5.4 `naming/k8s`（`github.com/goairix/rpc/naming/k8s`）
- **只读 Discovery**，不实现 `Registrar`。
- `New(cfg Config) (*Discovery, error)`：`Config{Client kubernetes.Interface, RestConfig *rest.Config, Namespace string, DefaultPortName string, WeightAnnotation string, WeightFunc func(discoveryv1.Endpoint, *discoveryv1.EndpointSlice) int, Logger *slog.Logger}`（支持 `InClusterConfig` 或外部注入 `kubernetes.Interface`）。
- 仅依赖最小 RBAC 权限 `endpointslices: get/list/watch`（不额外要求 `pods` 权限），监听 `discovery.k8s.io/v1` `EndpointSlice`（label selector `kubernetes.io/service-name=<serviceName>`），通过 List(RV) -> Watch(RV) 与 410 Gone 自动重 List+Watch 机制保证长时运行稳定，并通过 `fake.NewSimpleClientset()` 完整单测覆盖：
  - 仅发布 `Conditions.Ready == true` 且未 `Terminating` 的 endpoint；
  - 从 `EndpointSlice` 端口列表匹配 `DefaultPortName`（如 `"grpc"`）或首个 TCP 端口；
  - 支持从 `EndpointSlice` 注解或 `WeightFunc` 解析权重，并将 `Zone` 写入 `Instance.Metadata["zone"]` 供 `InstanceFilter` 实现同可用区优先。

### 5.5 `naming/registry`（`github.com/goairix/rpc/naming/registry`）
- 薄适配器，将 `github.com/goairix/registry.Registrar` / `registry.Discovery` 适配为 `rpc/naming.Registrar` / `rpc/naming.Discovery`，零冗余实现，方便 `goairix/app` 等内部微服务平滑接入。

---

## 6. 迁移与发布工程化

- **CI 矩阵（`.github/workflows/ci.yml`）**：遍历根模块与所有 `naming/*` 子模块，执行 `go vet`、`go test -race -count=1`、基准冒烟与 `govulncheck`。
- **多模块发布脚本（`.github/scripts/release.sh` & `.github/workflows/release.yml`）**：
  - 同时支持根模块 tag（`v1.0.0`）和子模块 tag（`naming/etcd/v1.0.0` 等），按 tag 前缀自动定位对应的 `go.mod` 与测试目录，生成按模块路径过滤的 Release Notes 并预热 `proxy.golang.org`。
- **文档**：编写 `MIGRATION.md`（完整列出 `v0.3.x` -> `v1.0.0` 破坏性变更对照表与迁移示例），同步更新 `README.md` 与 `AGENTS.md`。
- **Monorepo 下游适配**：更新根 `go.work` 纳入新子模块，并同步迁移 `app`、`example-order`、`example-user` 适配 GA API，确保全仓库构建测试全绿。
