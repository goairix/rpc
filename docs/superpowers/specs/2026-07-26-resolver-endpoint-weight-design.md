# gRPC Resolver 权重属性迁移设计

## 背景

项目使用 gRPC `v1.71.1`。当前 etcd resolver 把静态服务权重写入
`resolver.Address.BalancerAttributes`，自定义加权轮询 balancer 再从同一字段读取。

gRPC 已弃用 Endpoint 内 Address 的 `BalancerAttributes`。官方数据模型要求负载均衡
策略使用的 Endpoint 级信息保存在 `resolver.Endpoint.Attributes`，同时
`resolver.State.Addresses` 也正在被 `resolver.State.Endpoints` 取代。因此，仅把权重
移到 `Address.Attributes` 虽能消除编译告警，但会把负载均衡信息错误地放入供 SubConn
消费的连接属性中。

## 目标

- 不再读写 `resolver.Address.BalancerAttributes`。
- etcd resolver 使用 `resolver.State.Endpoints` 发布服务实例。
- 静态权重保存在 `resolver.Endpoint.Attributes`。
- 自定义加权轮询的选取比例、默认权重和动态更新行为保持不变。
- 同一 Endpoint 仅权重变化时复用已有 SubConn，不重建连接。
- 保持对只提供 `ResolverState.Addresses` 的调用方兼容，兼容路径使用默认权重。

## 方案比较

### 方案一：迁移到 Endpoint.Attributes（采用）

resolver 为每个服务实例创建一个只含单个 Address 的 Endpoint，并把权重写入该
Endpoint 的 Attributes。balancer 使用 `resolver.EndpointMap` 管理 SubConn，并从
Endpoint Attributes 读取权重。

该方案符合 gRPC 新数据模型，保持当前静态权重语义，且不会把权重参与连接属性比较。

### 方案二：迁移到 Address.Attributes

改动最小，也能消除弃用告警，但 `Address.Attributes` 明确用于 SubConn 和连接建立，
不是负载均衡策略属性。权重变化可能被误解为连接属性变化，因此不采用。

### 方案三：改用 gRPC 内置 weighted_round_robin

内置策略主要结合 ORCA 等运行时后端指标计算权重，与注册中心配置的静态权重不是等价
替换；同时会改变服务配置和故障回退语义，超出本次弃用迁移范围，因此不采用。

## 详细设计

### Resolver 输出

用 Endpoint 级辅助函数替换 Address 级辅助函数：

- `WithWeight(endpoint, weight)` 返回写入权重属性后的 Endpoint。
- `GetWeightFromEndpoint(endpoint)` 读取权重；属性缺失、类型错误或权重小于等于零时
  返回默认权重 100。

`updateTargetState` 对 store 中每个健康服务生成：

```text
Endpoint
├── Addresses: [{Addr: service address}]
└── Attributes: {WeightAddrInfo{Weight: configured weight}}
```

最终只填充 `resolver.State.Endpoints`，不再填充 `State.Addresses`。

### Balancer 状态

`weightedBalancer` 使用 `resolver.EndpointMap` 代替 `resolver.AddressMap`。每个
`weightedSubConn` 保存完整 Endpoint 和当前权重。

收到 resolver 更新时：

1. 优先处理 `ResolverState.Endpoints`。
2. 若 Endpoints 为空但 Addresses 非空，则把每个 Address 转成单地址 Endpoint，以默认
   权重兼容旧调用方。
3. 以 Endpoint 的地址集合识别已有 SubConn。
4. 已有 Endpoint 仅更新权重和地址数据，不重建 SubConn。
5. 新 Endpoint 使用其完整 Addresses 创建 SubConn。
6. 不再存在的 Endpoint 关闭并从映射删除。

picker 发布时直接使用 `weightedSubConn` 缓存的权重。

### 错误与边界

- 没有可用 Endpoint 或 Endpoint 不含 Address 时，返回
  `balancer.ErrBadResolverState`。
- 一个 Endpoint 可以包含多个可替代地址，创建 SubConn 时完整传递，避免只取第一个
  Address 而破坏 Endpoint 语义。
- 本次不处理 `balancer.ClientConn.NewSubConn` 的独立弃用提示。

## 测试与验收

- Endpoint 未配置权重、类型错误、零值或负值时返回默认权重 100。
- Endpoint 合法权重可正确读取。
- etcd resolver 发布 Endpoints，且不再发布 Addresses。
- 权重从 100 更新到 10/90 时复用已有 SubConn，并按 10/90 选取。
- 仅提供旧 Addresses 的状态仍可创建 SubConn，并使用默认权重。
- 空 Endpoint 被拒绝，不触发空地址 SubConn。
- `rg 'BalancerAttributes' naming/etcd balancer` 不再命中生产代码或测试。
- `go test ./...`、`go test -race ./...`、`go vet ./...`、`go build ./...` 通过。
- golangci-lint 不再报告 `naming/etcd/resolver.go` 的 `BalancerAttributes` 弃用告警。

## 非目标

- 不替换现有自定义加权轮询算法。
- 不引入 ORCA 或运行时负载指标。
- 不处理 `NewSubConn` 弃用问题。
- 不改变 etcd 中的服务元数据格式。
