# GoAirix RPC 架构与技术细节（v1.0 GA）

本文面向框架维护者、架构师与核心开发者，系统披露 `github.com/goairix/rpc` v1.0 GA 的多模块架构设计、核心子系统实现原理、并发模型、零分配性能工程与安全边界。

---

## 1. 设计目标与多模块拓扑

`github.com/goairix/rpc` v1.0 的核心演进目标是**「核心零绑定、后端可插拔、治理默认安全、热路径零分配」**。

### 1.1 多模块依赖拓扑

```mermaid
flowchart TB
    subgraph Root["根模块 github.com/goairix/rpc (Go 1.25+, 零注册中心 SDK)"]
        Server["Server / RegisterService[T]\n延迟发布 · Drain · Shutdown"]
        Client["Client 连接池\n单飞建连 · 自愈 · 服务级隔离"]
        Naming["naming 核心抽象\nRegistrar · Discovery · Watcher\n连接级 NewResolverBuilder"]
        Static["naming/static\n静态/内存发现"]
        Endpoint["endpoint\nWeight · Metadata(Properties)"]
        Balancer["balancer\nweighted_round_robin\n(平滑加权 + Vose Alias)"]
        Gov["治理与可观测性\nbreaker · retry(Budget) · limiter\nerrors(ErrorInfo) · metrics · middleware · health"]

        Server --> Naming
        Server --> Gov
        Client --> Naming
        Client --> Balancer
        Client --> Gov
        Naming --> Endpoint
        Balancer --> Endpoint
        Static --> Naming
    end

    Etcd["naming/etcd\netcd v3.7.5 (Go 1.26+)"] --> Naming
    Consul["naming/consul\nConsul API v1.35.1 (Go 1.26.10+)"] --> Naming
    Nacos["naming/nacos\nNacos SDK v2.3.6 (Go 1.25+, 兼容 Nacos 2.x/3.x)"] --> Naming
    K8s["naming/k8s\nclient-go v0.37.4 (Go 1.26+, 只读 EndpointSlice)"] --> Naming
    Reg["naming/registry\ngoairix/registry v0.1.0 (Go 1.26.11+)"] --> Naming
```

### 1.2 依赖纯净度约束

根模块 `go.mod` 仅依赖 Go 标准库、`google.golang.org/grpc`、`google.golang.org/protobuf`、`google.golang.org/genproto/googleapis/rpc`、`go.opentelemetry.io/otel` 与 `golang.org/x/time`。CI 强制门禁校验根模块不得引入：

- 任何注册中心 SDK（`etcd`、`consul`、`nacos`、`k8s.io/*`、`goairix/registry`）
- 重型日志或历史废弃库（`go.uber.org/zap`、`github.com/pkg/errors`、`github.com/golang/protobuf`、`github.com/gogo/protobuf`）

同时，所有 `naming/*` 子模块拥有独立 `go.mod` / `go.sum`，严禁提交相对路径 `replace => ../..`，支持独立 SemVer 演进与发版。

---

## 2. 服务注册与发现引擎

### 2.1 连接级 Resolver 与 Watcher 契约

- **禁止全局 Resolver 注册**：`naming.NewResolverBuilder` 返回连接级 `grpcResolver.Builder`，通过 `grpc.WithResolvers(...)` 绑定到单个 `grpc.ClientConn`，彻底消除进程内多注册中心/多集群/测试并行的全局状态污染。
- **原子初始快照契约**：所有 `naming.Discovery.Watch(ctx, serviceName)` 必须在返回 `naming.Watcher` 之前完成初始同步（如 etcd `Get(R) -> Watch(R+1)`、Consul 初始查询取 `WaitIndex`、K8s `List(RV) -> Watch(RV)`、Nacos 先 `Subscribe` 再 `SelectInstances`），并将初始快照作为首次 `Watcher.Next(ctx)` 返回值，避免冷启动丢事件。
- **实例归一化、去重与排序**：`discoveryResolver.publish` 执行严格流水线：
  1. 仅保留 `Status == StatusUp` 且 `Address != ""` 的实例；
  2. 依次应用全部 `naming.InstanceFilter`；
  3. 针对滚动重启期间同 `Address` 出现新旧双实例的场景，按 `RegisterTime` 更大（相同时按 `ID` 字典序更大）确定性去重；
  4. 按 `Address` 排序后构造 `[]grpcResolver.Endpoint`，挂载 `endpoint.WithEndpointWeight` 与 `endpoint.WithEndpointMetadata`；
  5. 当全部实例下线时显式推送**非 nil 空切片** `[]grpcResolver.Endpoint{}`，确保 gRPC 及时摘除所有死亡连接。
- **自动重连与周期兜底**：`Watch` 异常中断时采用指数退避（`100ms` → `5s`）自动重建流；同时提供默认 `2h` 周期 `GetInstances` 全量兜底同步（可通过 `naming.WithResyncInterval` 调整或关闭）。

### 2.2 后端实现原理横向对比

| 后端 | 注册机制 | 发现与实时同步机制 | 关键健壮性设计 |
| :--- | :--- | :--- | :--- |
| **`naming/etcd`** | 单 client 复用；Grant 租约 + Put `/<ns>/<svc>/<id>` + KeepAlive；租约丢失自动重建并保持稳定 `ID`/`RegisterTime`/key | 线性 `Get(prefix)` 取 `rev`，`Watch(WithRev(rev+1))` 连续监听 | • 自身 key Watch 监听控制面权重/状态修改，支持 compaction 线性重同步、瞬断退避恢复与静默断流 resync，遇永久错误（如 `PermissionDenied`）快速退出<br>• 锁外执行网络 I/O，不阻塞 `Close()`<br>• 同 `ServiceName` 注册幂等；部分失败自动 `Revoke` 租约 |
| **`naming/consul`** | `Agent.ServiceRegister` + TTL Check 定时 `UpdateTTL` 心跳（间隔 `TTL/3`，下限 `20ms`） | `Health.Service` Blocking Query 长轮询（`WaitIndex` + `WaitTime`） | • 仅通过 `Transport.DialContext` 限制建连超时，不误杀长轮询<br>• `LastIndex == 0` 钳位为 `1`，避免 Consul 协议空转 100% CPU<br>• 默认 `PassingOnly=true` 仅发现健康通过实例 |
| **`naming/nacos`** | 临时实例 `RegisterInstance`（SDK 内部 gRPC 心跳保活）；自动隔离临时 `LogDir`/`CacheDir` 并在 `Close()` 清理 | 先 `Subscribe` 推送再 `SelectInstances` 初始快照 | • 显式启用 `UpdateCacheWhenEmpty: true` 并识别 `"empty"` 回调，解决 Nacos SDK 最后实例下线拒清缓存顽疾<br>• 经真实 Nacos `v3.3.1` 实测兼容 2.x/3.x gRPC 数据面 |
| **`naming/k8s`** | **刻意只读**（K8s 中由 Deployment / Service / ReadinessProbe 托管生命周期） | `List` + `Watch` `discovery.k8s.io/v1` `EndpointSlice` | • 仅需最小 RBAC（`endpointslices` `get/list/watch`）<br>• 严格过滤 `Ready != true` 或 `Terminating == true` 端点<br>• `labels.SelectorFromSet` + 字符校验防 Selector 注入；按 TCP 匹配 `DefaultPortName`；支持注解 `rpc.goairix.io/weight` 与自定义 `WeightFunc` |
| **`naming/registry`** | 薄适配器桥接 `github.com/goairix/registry.Registrar` | 薄适配器桥接 `github.com/goairix/registry.Discovery` | • 自动生成默认 UUID v4 实例 ID 与 `RegisterTime`<br>• `Update` 保护不可变身份字段且仅成功后更新缓存<br>• `discovery.Close()` 联动关闭全部活跃 watcher |
| **`naming/static`** | 无（静态配置） | 内存快照 + `Update` 广播 | • 支持动态热更新、零外部依赖，适合联调与固定上游 |

---

## 3. 服务端生命周期与零停机摘流

### 3.1 Listen-Before-Register 与失败回滚

1. 调用 `rpc.RegisterService[T](srv, registerFn, impl, opts...)` 时：
   - 校验服务名（防空串、空白、`/`、`..` 路径穿越）与 `draining` 状态，确保失败前不绑定 gRPC Handler；
   - 若 `ServeListener` 尚未启动，仅缓存到待发布集合（按 `ServiceName` 去重），**不提前将健康状态置为 `SERVING`**，也不调用 `Registrar.Register`。
2. 调用 `Serve()` / `ServeListener(lis)` 后：
   - 先拿到真实监听地址（原生支持 `:0` 随机端口与 `WithAdvertiseAddress` 覆盖）；
   - 逐个发布待注册服务，注册成功后才将对应 gRPC Health 状态置为 `SERVING`；
   - 若任一服务发布失败，逆序回滚所有已发布服务（注销注册中心并将健康状态回滚为 `NOT_SERVING`），复位 `serving = false` 以便重试；若是 `Serve()` 自建监听器则自动关闭；
   - 进入 `grpcServer.Serve(lis)` 前最后复核 `draining`，防止与并发摘流竞态。

### 3.2 `Drain` 与 `Shutdown` 两阶段零停机停服

```mermaid
sequenceDiagram
    participant K8s as K8s / 进程信号
    participant Srv as rpc.Server
    participant Health as grpc.health.v1
    participant Reg as naming.Registrar
    participant GRPC as grpc.Server

    Note over K8s,GRPC: 阶段 1：K8s preStop 调用 srv.Drain(ctx)（可选，幂等）
    K8s->>Srv: Drain(ctx)
    Srv->>Health: Shutdown() (全服务置 NOT_SERVING)
    Srv->>Reg: 并发 Deregister 所有实例 (10s 兜底超时)
    Reg-->>Srv: 完成，记录 drainedAt = time.Now()
    Note over Srv,GRPC: 监听保持开放，在途与剩余传播期 RPC 正常处理
    Srv-->>K8s: Drain 返回

    Note over K8s,GRPC: 阶段 2：收到 SIGTERM 调用 srv.Shutdown(ctx)
    K8s->>Srv: Shutdown(ctx)
    Srv->>Srv: 等待 deregisterDone 完成
    Srv->>Srv: remain = shutdownDrainDelay - time.Since(drainedAt)
    opt remain > 0
        Srv->>Srv: 等待 remain（期间可被 ctx 超时中断）
    end
    Srv->>GRPC: GracefulStop()
    alt ctx 超时或取消
        Srv->>GRPC: Stop() 强制终止
    end
    GRPC-->>Srv: 停服完成
    Srv-->>K8s: Shutdown 返回（保留 deregisterErr）
```

该设计解决了两个经典停服问题：
- 若未提前 `Drain` 直接 `Shutdown`：保证**先等注册中心摘除完成**，再完整等待 `shutdownDrainDelay`，杜绝“注册中心慢注销导致未摘除就停服”。
- 若 K8s `preStop` 已提前 `Drain` 并等待了一段时间：`Shutdown` 自动扣除已流逝时间，不重复空等。

---

## 4. 客户端连接池与拦截器管线

### 4.1 统一 `Client` 连接池机制

- **强制传输安全**：`NewClient` 必须显式指定 `WithTLS(creds)` 或 `WithInsecure()`，否则返回 `ErrNoTransportSecurity`，防止生产环境误用明文连接。
- **单飞建连（Singleflight）与 `Remove` 代次防竞态**：同一 `cacheKey` 并发 `Conn`/`DialAddress` 仅触发一次底层 `grpc.NewClient`；若建连途中并发调用 `Remove(key)`，`removedGen` 递增使在途建连结果自动失效关闭并重新建连，避免把已淘汰连接写回缓存。
- **Shutdown 连接自愈**：命中缓存时检查 `conn.GetState() != connectivity.Shutdown`，已关闭连接自动剔除并重建。
- **按服务隔离熔断器**：`WithDefaultBreaker(opts...)` / `WithBreakerFactory(fn)` 为每个逻辑服务名（`DialAddress` 会剥离内部 `"addr:"` 前缀）创建独立熔断器实例，避免单一依赖故障拖垮其他服务调用。

### 4.2 拦截器执行顺序

**服务端（Unary & Stream，自外向内）**：

```
Recovery -> Logging -> Metrics -> ErrorHandling -> [ConcurrencyLimiter] -> [MethodLimiter] -> [RateLimiter] -> Business Handler
```

- `Recovery` 在最外层兜底 panic 并输出带调用栈的错误日志，转为 `codes.Internal`（脱敏模式隐藏内部细节）；
- 所有限流拦截器（全局令牌桶、方法级限流、最大并发数）均自动放行 `/grpc.health.v1.Health/` 健康检查，防止高压下探针失败引发误杀重启。

**客户端 Unary（自外向内）**：

```
ClientLogging -> ClientMetrics -> ClientTimeout -> Retry -> CircuitBreaker -> gRPC Transport
```

- `ClientLogging` / `ClientMetrics` 位于最外层，观测完整端到端调用耗时与最终结果；
- `ClientTimeout` 置于 `Retry` 之外，作为单次业务调用的总超时预算（若调用方 `ctx` 已有更早 Deadline 则尊重调用方）；
- `Retry` 位于 `CircuitBreaker` 之外：若熔断器已开路（`breaker.IsCircuitOpen(err)`），`Retry` 立即终止不再重试；
- **客户端 Stream 拦截器**：仅包含 `StreamClientLogging -> StreamClientMetrics`，**刻意不包含 `ClientTimeout` 与 `Retry`**，避免误杀长连接双向流。

---

## 5. 负载均衡与端点元数据透传

### 5.1 `weighted_round_robin` 双模式调度器

`balancer` 包基于 gRPC 官方 `endpointsharding` + `pickfirst`（开启 `pickfirst.EnableHealthListener`）实现健康感知的加权轮询，根据归一化总权重自动选择最优调度算法：

- **平滑加权轮询（Smooth WRR，归一化总权重 `<= 4096`）**：预计算最大公约数约分后的平滑调度表，热路径仅 1 次 `atomic.Uint64.Add(1)` + 数组索引，流量分布高度均匀；
- **Vose Alias 算法（归一化总权重 `> 4096` 或溢出）**：构建 O(N) 概率别名表，热路径使用 Go `math/rand/v2` 每 P 无锁 PRNG，彻底消除多核原子计数器争用，O(1) 采样。
- **防 False Sharing**：`weightedPicker` 在 `next atomic.Uint64` 与只读切片字段之间显式填充 `[56]byte`，避免多核写热点拖慢只读字段缓存行。

### 5.2 `endpoint.Metadata` 透传机制

`naming` 通用 Resolver 会将每个实例的完整元信息通过 `endpoint.WithEndpointMetadata` 注入到 `grpcResolver.Endpoint.Attributes`：

- `endpoint.Metadata` 包含 `ID`、`ServiceName`、`Address`、`Version`、`Env`、`Weight`、`Status`、`Tags`、`Properties`、`RegisterTime`；
- 内部使用实现了 `Equal(any) bool` 的包装类型存储（用 `slices.Equal` + `maps.Equal` 比较），**规避 gRPC `attributes.Attributes.Equal` 比较含 slice/map 结构体时触发的 runtime panic**；
- 读写均执行深拷贝，确保属性不可变，供自定义 Balancer/Picker 实现泳道、灰度、区域亲和路由。

---

## 6. 容错治理、标准错误与可观测性

### 6.1 熔断器（`breaker`）

- 三态机：`StateClosed` → 连续失败达 `failureThreshold` → `StateOpen` → 等待 `timeout` 后按 `halfOpenRetryInterval` 节流放行探测 → `StateHalfOpen` → 连续成功达 `successThreshold` → `StateClosed`。
- 默认失败判定 `DefaultIsFailure(err)`：**明确排除业务错误（`errors.IsBusinessError`）与调用方主动取消（`context.Canceled` / `codes.Canceled`）**，避免正常业务拒绝或客户端超时取消误触发雪崩熔断。

### 6.2 重试与预算（`retry`）

- **Full Jitter 退避**：`delay = rand(0, min(InitialBackoff * Multiplier^(attempt-1), MaxBackoff))`，防止下游恢复瞬间的重试惊群（Thundering Herd），并防范指数倍率溢出 `time.Duration`。
- **仅重试明确可重试 gRPC 状态码**：非 gRPC 普通 Go 错误（`status.FromError` 返回 `ok == false`）、`breaker.IsCircuitOpen` 错误与 `context.Canceled` 均不重试。
- **重试预算（`retry.Budget`）**：每次原始请求按 `retryRatio`（典型 `0.2`，即最多 20% 额外重试流量）补充令牌，并按 `minRetriesPerSec` 提供低 QPS 保底配额，故障期间自动抑制重试放大效应。

### 6.3 标准错误体系（`errors`）

- 严格遵守 gRPC 协议规范，仅使用标准状态码 `codes.Code`（`0..16`），业务语义通过 `google.rpc.ErrorInfo` 承载（`Reason`、`Domain`、`Metadata`），天然兼容 Envoy / Istio 与跨语言客户端。
- 业务错误在 `ErrorInfo.Metadata` 中写入 `rpc.error_class = "business"`；客户端/服务端 `IsBusinessError(err)` 先检查 `Any.TypeUrl` 是否为 `type.googleapis.com/google.rpc.ErrorInfo`，对普通系统错误零 protobuf 解包、零内存分配。
- 开启 `WithSanitizeErrors(true)` 后，未显式包装的未知内部错误对外统一脱敏为 `codes.Unknown: "internal server error"`，防止 SQL/路径/堆栈泄漏。

### 6.4 实例级可观测性（`metrics` + `middleware`）

- **实例级 `metrics.Recorder`**：完全移除全局 Meter 单例，通过 `metrics.NewRecorder(meter, namespace)` 显式注入。
  - 指标列表：
    - `<ns_>rpc_server_requests_total`（标签：`method`、`status`）
    - `<ns_>rpc_server_request_duration_seconds`（标签：`method`）
    - `<ns_>rpc_client_requests_total`（标签：`method`、`status`）
    - `<ns_>rpc_client_request_duration_seconds`（标签：`method`）
  - **高基数防 OOM**：内置无锁热路径缓存，最多缓存 `1024` 组 `(method, status)` 属性集，超出后自动折叠到 `method="_other"`（最多 `64` 个 status 桶，再溢出折叠到 `status="_other"`），防止恶意动态路径撑爆内存与 Prometheus TSDB。
- **结构化日志（`log/slog`）与 Trace 关联**：
  - 自动从 `ctx` 提取有效的 OpenTelemetry `SpanContext`，附加 `trace_id` 与 `span_id` 字段；
  - 日志分级：成功请求仅在 `Debug` 级别输出（生产 `Info` 级别零日志开销），业务错误记 `Info`，系统错误记 `Error`。

---

## 7. 性能工程与热路径基准

关键热路径均经过消除锁争用与零堆分配优化（`sync.Pool` 复用拦截器链状态、预构造 OTel `attribute.Set`、原子读快路径、缓存行填充）：

| 基准项 | 实测耗时（Apple Silicon） | 堆内存分配 |
| :--- | :--- | :--- |
| `WeightedPickerAliasParallel` | `~2.20 ns/op` | `0 B/op, 0 allocs/op` |
| `CircuitBreakerSuccessParallel` | `~0.53 ns/op` | `0 B/op, 0 allocs/op` |
| `UnaryChain`（拦截器链调度） | `~21.34 ns/op` | `0 B/op, 0 allocs/op` |
| `StreamChain`（流拦截器链调度） | `~21.00 ns/op` | `0 B/op, 0 allocs/op` |
| `RecorderRecordServerRequest` | `~16.20 ns/op` | `0 B/op, 0 allocs/op` |

可随时运行基准回归命令校验：

```bash
GOWORK=off go test ./balancer ./breaker ./middleware ./metrics -run '^$' -bench . -benchmem -count=3
```

---

## 8. 安全边界清单

1. **客户端传输安全显式化**：禁止隐式明文，`WithTLS(nil)` / `WithServerTLS(nil)` 立即报错拒绝启动。
2. **输入与路径安全**：`naming.ValidateServiceName` 严格拒绝空串、空白符、`/`、`\` 及相对路径段；`naming/k8s` 使用 `labels.SelectorFromSet` 与字符白名单杜绝 Label Selector 注入。
3. **资源上限保护**：服务端支持 `WithServerLimits(maxRecv, maxSend, maxConcurrentStreams)`、`WithMaxInFlight`、`WithMethodLimiter`、`WithLimiter` 四重防护。
4. **敏感信息保护**：服务端默认建议关闭 `WithReflection(false)` 并开启 `WithSanitizeErrors(true)`。
5. **最小权限原则**：`naming/k8s` 仅实现只读发现，生产 RBAC 仅需 `discovery.k8s.io/endpointslices` 的 `get/list/watch`。
