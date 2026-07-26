# AGENTS.md

本文件适用于整个仓库，供在本项目中工作的 AI 编码代理使用。除非用户明确撤销，禁止使用
Git worktree。

## 项目定位

这是一个基于 gRPC-Go 的轻量 RPC 框架，模块路径为 `github.com/dysodeng/rpc`，要求
Go 1.23+。项目提供：

- gRPC 服务端封装、服务注册与客户端服务发现；
- 基于 etcd v3 的注册、租约续期、恢复、watch 和注销；
- `pick_first`、`round_robin`、自定义 `weighted_round_robin`；
- 熔断、重试、限流、错误转换、日志、指标、健康检查和中间件链。

仓库没有 Makefile、CI 配置或代码生成步骤。公开 API 主要由 Go 导出类型和函数组成，
修改接口、默认值、etcd key/JSON 格式或负载均衡名称时要按兼容性变更处理。

## 事实来源

判断当前行为时按以下优先级取证：

1. 当前实现和对应测试；
2. `go.mod` 中锁定的依赖版本；
3. `README.md`；
4. `docs/superpowers/specs/` 和 `docs/superpowers/plans/`。

`docs/superpowers/` 下的文件是历史设计和实施记录，不是可直接复制的当前实现规范。其中
部分示例仍使用已经弃用的 `resolver.Address.BalancerAttributes`、旧 balancer 或旧
registry 生命周期。不要为了“与计划一致”把已迁移的代码改回旧 API。

## 目录与职责

- `server.go`：创建 gRPC server、组装默认拦截器、反射注册业务服务、启动和停止服务。
- `discovery.go`：创建客户端连接，配置 resolver、负载均衡、keepalive、熔断和重试。
- `config/`：服务端与 etcd 的公开配置结构。
- `metadata/`：服务注册接口以及持久化到 etcd 的服务元数据 JSON 模型。
- `naming/registry.go`：注册中心抽象和状态变更回调。
- `naming/etcd/builder.go`：gRPC resolver builder 和 etcd 发现客户端初始化。
- `naming/etcd/resolver.go`：监听服务前缀、过滤状态、发布带权重的 resolver endpoints。
- `naming/etcd/registry.go`：注册中心入口、自身 key watch、回调和整体关闭流程。
- `naming/etcd/registration.go`：单个服务实例的身份、租约、KeepAlive 和恢复生命周期。
- `balancer/`：基于 endpoint sharding 和 pick-first leaf 的平滑加权轮询。
- `middleware/`：Unary/Streaming 服务端拦截器链及内置中间件。
- `breaker/`、`retry/`、`limiter/`：客户端容错和服务端限流。
- `errors/`：框架错误与 gRPC status 的转换。
- `logger/`、`metrics/`、`health/`：日志、OpenTelemetry 指标和健康检查。

## 核心数据流

服务端注册链路：

```text
Server.RegisterService
  -> 调用生成代码的 RegisterXxxServer
  -> ServiceRegister.RegisterMetadata
  -> Registry.Register
  -> 创建稳定 InstanceID/key
  -> Grant + 带 Lease 的 Put + KeepAlive
  -> 启动租约维护、自身 key watch 和状态回调分发
```

客户端发现链路：

```text
ServiceDiscovery.ServiceConn
  -> etcd Builder/Resolver
  -> watch /<namespace>/<serviceName>/
  -> 只保留 status=up 的实例
  -> resolver.State.Endpoints 携带权重
  -> endpoint sharding 管理子连接
  -> weighted picker 执行平滑加权轮询
```

默认 namespace 是 `grpc`，服务 key 格式固定为：

```text
/<namespace>/<serviceName>/<instanceID>
```

## 不可破坏的 etcd 注册约束

- 同一 registry 生命周期内，同一 `serviceName` 的重复 `Register` 必须幂等。
- `InstanceID`、service key 和 `RegisterTime` 在一次进程注册生命周期内必须稳定。
- 租约丢失后只能对同一个 key 重新 Grant/Put/KeepAlive；不能创建新 UUID。
- registry 生命周期内只维护一个 etcd client。不要因一次健康探测失败替换 client；
  clientv3 自身负责连接恢复。
- 新租约建立过程中任一步失败，都要取消对应 context，并尽力撤销已申请的租约。
- `Unregister`/`Close` 必须先阻止恢复，再取消服务 context、等待后台 goroutine、撤销当前
  租约；整体 `Close` 最后关闭唯一 client，并保持幂等。
- 自身 key watch 只在首次成功注册后启动一次。租约恢复不得再启动 watch 或回调分发
  goroutine。
- watch 从注册 Put 的 revision + 1 开始；发生 compaction 时先线性 Get 当前值，再从
  Get revision + 1 恢复。意外通道关闭可退避重试，非 compaction 的 canceled response
  视为终止。
- watch 收到外部治理更新时，保留本地不可变字段：`ServiceName`、`Address`、
  `InstanceID`、`RegisterTime`；其余最新元数据要写回缓存，供下次租约恢复复用。
- 回调列表在锁内复制、锁外调用。回调允许重入注册/注销；传给回调的数据必须深拷贝，
  不能让回调修改内部缓存。
- goroutine、ticker、timer、watch 和 KeepAlive 必须由明确的 context/cancel 所有。
  新增并发路径时优先增加可重复运行的 race 测试。

管理端修改实例元数据时，必须 Get 原 key、修改 JSON，再使用原 lease ID Put 回同一 key。
普通的不带 lease 的 Put 会让 key 脱离服务生命周期并成为永久 key。

## Resolver 与负载均衡约束

- Resolver 仅发布 `metadata.ServiceStatusUp` 的实例。`down`、`starting` 和 `stopping`
  必须从可选 endpoint 中移除，恢复为 `up` 后再加入。
- 权重存放在 `resolver.Endpoint.Attributes`；缺失、类型错误、零或负权重统一回退到
  `100`。
- 新代码使用 `WithEndpointWeight` 和 `GetWeightFromEndpoint`。
  `WithWeight`/`GetWeightFromAddr` 只为外部旧地址调用方的源码兼容保留；仓库内部不得调用
  它们，旧 `State.Addresses` 的权重通过 `GetWeightFromEndpoint` 兼容读取和测试。
- 不要重新使用已弃用的 `BalancerAttributes`，也不要重新实现依赖已弃用
  `NewSubConn` 管理方式的自定义子连接状态机。
- `weighted_round_robin` 使用 gRPC `endpointsharding` 管理每个逻辑 endpoint，
  子策略为 `pickfirstleaf`；父 picker 只对 Ready 子 picker 做加权选择。小权重总和使用
  预计算的平滑轮询表，超出上限时使用 alias table，不能通过整数缩放放大低权重节点。
- 仅修改权重必须刷新 picker，但不能重建 SubConn；endpoint 地址集合变化可以触发
  SubConn 替换。
- 显式空的 `Endpoints` 与 `nil Endpoints` 含义不同：只有 nil 才从旧
  `State.Addresses` 兼容转换。
- 所有子连接不可用时要保留 gRPC child balancer 的原始连接状态和错误 picker。
  不要把 `TransientFailure` 提前伪装为 `Connecting` 或 `Ready`。
- `weightedPicker.Pick` 的选择表在构造后不可变，请求路径只用原子序号选择，不能重新引入
  全局互斥锁，也不要在持锁期间调用子 picker。
- 默认客户端策略是 `round_robin`；只有显式选择 `rpc.WeightedRoundRobin` 才使用权重。
- Resolver 必须先线性读取完整快照，再从快照 revision + 1 建立 watch；定时全量同步后要
  过滤不高于快照 revision 的积压事件，避免旧事件回滚权重或实例状态。
- 每个 etcd Builder 拥有独立 client。`ServiceDiscovery` 通过 `grpc.WithResolvers`
  绑定传入 Builder；所有由它创建的连接关闭后，再调用 `Builder.Close`，该操作是幂等的。

## 公开 API 与行为兼容

- `ServiceRegister` 采用嵌入 `metadata.UnimplementedServiceRegister` 的前向兼容模式。
- `Server.RegisterService` 通过反射调用生成的 gRPC 注册函数；修改反射检查时要覆盖参数
  数量、`*grpc.Server` 和具体服务接口的可赋值性。
- `naming.Registry` 是公开接口。增加方法会破坏所有第三方实现，除非任务明确要求，
  不要扩展它。
- 保持负载均衡字符串 `pick_first`、`round_robin`、`weighted_round_robin` 稳定。
- 保持 `ServiceMetadata` JSON 字段名和 etcd key 层级稳定；这是注册端、resolver 和外部
  管理端共同使用的协议。
- 系统错误码范围为 10000–10999，业务错误码范围为 11000–19999。业务错误不应计入
  熔断失败。
- 未被当前任务覆盖的现有怪异行为不要顺手修复；先补测试并确认兼容性影响。

## 当前已知风险

触及相关代码时必须先补回归测试，但不要在无关任务中顺手重构：

- `grpcResolver.Register` 是进程级注册表；直接使用全局 `etcd:///` 时仍是最后注册的
  Builder 生效。框架内部必须走 `ServiceDiscovery` 的连接级 resolver 绑定。
- Resolver 的 watch、ticker、ResolveNow 和 Close 共享同一个取消生命周期；修改时仍要
  验证 revision 衔接、compaction、watch 通道关闭、永久错误、重复 Close 和 goroutine
  退出。
- `logger.Logger()` 依赖调用方先执行 `logger.Init`；不要假定它总是非 nil。
- `EtcdConfig.DialTimeout`、`ServiceRegisterMetadata.AppName` 和 breaker 的
  `halfOpenRetryInterval` 当前没有完整运行时语义。不要仅因字段存在就在文档中承诺行为。
- README 的能力列表可能落后于实现；例如权重能力应以 `discovery.go`、`balancer/` 和测试
  为准。

## 编码约定

- 遵循标准 Go 风格；修改的 `.go` 文件必须经过 `gofmt`，涉及 import 时优先使用
  `goimports`。
- import 分组保持标准库、项目包、第三方包清晰；已有别名如 `grpcResolver`、
  `clientv3`、`rpcError` 应保持一致。
- 对外导出标识符添加准确注释；项目现有注释以中文为主，新增说明优先使用简洁中文。
- 首选小而明确的内部函数、窄接口和 table-driven tests；不要引入抽象只为单次调用。
- 并发状态必须说明所有权并由 mutex、context 或 channel 明确保护。不要复制包含 map、
  slice 的元数据后直接交给外部回调。
- 错误要带操作上下文并保留原始 cause；清理多个资源时继续清理剩余资源，再用
  `errors.Join` 汇总。
- 不新增依赖，除非标准库和现有依赖无法合理完成任务，并且用户明确接受。
- 不要修改生成物或大规模格式化无关文件；保留用户已有未提交改动。

## 测试策略

测试使用标准库 `testing`，内部生命周期测试使用同包测试和线程安全 fake client。
修改行为前先写能够失败的回归测试。

常用定向命令：

```bash
go test ./naming/etcd -run 'TestName' -count=1
go test -race ./naming/etcd -run 'TestName' -count=1
go test ./balancer -run 'TestName' -count=1
go test -race ./balancer -run 'TestName' -count=1
```

完整验证：

```bash
go fmt ./...
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go build ./...
```

本机可使用无需认证的 etcd：

```bash
ETCD_INTEGRATION_ENDPOINT=127.0.0.1:2379 \
  go test ./naming/etcd \
  -run '^TestEtcdRegistrationLifecycleIntegration$' \
  -count=1 -v
```

集成测试必须使用唯一 namespace，并在成功和失败路径都清理 key、租约和 client；不得读取、
修改或删除不属于测试 namespace 的数据。

按改动范围至少执行：

| 改动范围 | 必须验证 |
|---|---|
| `naming/etcd/registration.go`、`registry.go` | 定向单测、完整 etcd 单测、race、真实 etcd 集成测试 |
| `naming/etcd/resolver.go` | resolver 状态/权重测试、完整 etcd 单测、race |
| `balancer/` | picker 分布、权重热更新、地址变化、失败状态测试、race |
| `server.go`、`discovery.go`、公开接口 | `go test ./...`、`go vet ./...`、`go build ./...` |
| middleware、breaker、retry、limiter、errors | 为变更补单测，再执行完整验证 |

性能相关改动还应运行对应 benchmark 并保留 `-benchmem` 结果：

```bash
go test ./balancer ./breaker ./middleware ./metrics \
  -run '^$' -bench . -benchmem -count=3
```

根目录 `pre-commit` 会修改暂存的 Go 文件，还可能联网安装 `goimports`，并假定本机已有
`shadow` 和 `golangci-lint`。不要把它作为唯一验证；优先显式执行上面的确定性命令。

## Git 与交付

- 禁止创建或使用 worktree。
- 开始前检查 `git status --short --branch`；不要覆盖、回退或提交用户的无关改动。
- 提交应小而聚焦，沿用仓库现有的 Conventional Commit 风格，例如
  `fix: ...`、`refactor: ...`、`test: ...`、`docs: ...`。
- 不要改写历史设计文档来伪装当前完成状态；需要记录新设计时新增文件。
- 未经用户明确要求，不要 push、合并、创建 tag 或发布版本。

## 完成定义

只有在以下条件全部满足后，才能声称任务完成：

1. 行为由测试或可复现命令验证，而不是仅凭代码阅读；
2. 并发或生命周期改动通过相关 `-race` 测试；
3. etcd 生命周期改动通过真实 etcd 集成测试；
4. `go vet ./...` 和 `go build ./...` 通过；
5. 没有遗留 goroutine、ticker、租约、watch、SubConn 或 client；
6. 公开 API、etcd 协议和默认值的兼容性影响已经说明；
7. `git diff` 只包含本次任务需要的文件。
