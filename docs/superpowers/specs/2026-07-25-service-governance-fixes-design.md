# 服务治理动态刷新修复设计

## 背景

现有实现已经能把 etcd 中的服务状态和权重写入 gRPC resolver 状态，也注册了
`weighted_round_robin` balancer。但该 balancer 基于 gRPC `base` balancer 构建；
`base` 用于复用 SubConn 的地址映射会忽略 `BalancerAttributes`，因此同一地址仅修改
权重时，重建 picker 仍会读取首次缓存的权重。结果是初始权重有效，运行时调权不生效。

Registry 的自身 key watch 还缺少通道关闭、取消和生命周期处理，存在 watch 失效后
空转或静默退出的风险。Resolver 的缺省权重为 1，也与计划规定的 100 不一致。

## 目标

- 同一服务地址的权重变化后，下一次 picker 刷新使用新权重。
- 权重变化不关闭或重建已有 gRPC SubConn。
- 保持公开的 `WeightedRoundRobin`、`WithServerOnStatusChange` 等 API 不变。
- 无权重、非法权重或非正权重统一回退为 100。
- Registry watch 在关闭、取消和临时中断时有明确、可终止的行为。
- 为状态过滤、权重读取、动态 picker 刷新、平滑加权分布和 watch 事件处理增加测试。

## Balancer 设计

用完整的自定义 `balancer.Balancer` 替换 `base.NewBalancerBuilder`，仍保留现有
`weighted_round_robin` 注册名称。

Balancer 为每个逻辑地址维护一个条目：

- 最新的 `resolver.Address`，包含当前权重；
- 已建立的 `balancer.SubConn`；
- 当前连接状态。

收到 resolver 更新时，按 `Addr`、`ServerName` 和连接属性匹配逻辑地址：

1. 新地址创建 SubConn 并连接。
2. 已存在地址只替换条目中的最新 `resolver.Address`，不创建新 SubConn。
3. 删除的地址关闭并移除对应 SubConn。
4. 每次地址或连接状态变化后，用所有 Ready 条目的最新地址重建 picker。

这样权重变化会立即进入新 picker，同时保留原连接。Picker 继续使用平滑加权轮询；
每次 picker 重建会重置平滑轮询的瞬时状态，这是配置变化时可接受且确定的行为。

## Resolver 与默认权重

Resolver 继续通过 `BalancerAttributes` 传递权重，因为该字段只影响负载均衡，不应改变
连接身份。`GetWeightFromAddr` 对缺失、类型错误和非正权重统一返回 100。

状态为 `down`、`starting` 或 `stopping` 的实例继续从 resolver store 中删除；恢复
为 `up` 时重新加入。

## Registry Watch 设计

注册 Put 成功后，使用 Put 响应 revision 加一作为 watch 起点，消除“Put 完成到 watch
建立之间”的事件丢失窗口。Watch 使用可取消 context，并受 registry `stopCh` 控制。

读取 watch 通道时检查 `ok`、`Canceled` 和错误：

- registry 关闭时立即退出并取消 watch；
- 通道意外关闭时，从最后处理 revision 的下一 revision 重建 watch；
- compacted revision 先线性读取 key 的当前值并触发回调，再从读取响应 revision 的下一
  revision 恢复，避免遗漏已被压缩的状态变更；
- 非 compaction 的取消属于不可恢复错误，记录原因后终止对应 watch；
- 通道关闭重试使用可由 `stopCh` 中断、最大 5 秒的指数退避，避免空转；
- 事件反序列化失败时记录日志并继续处理后续事件。

回调列表在锁内复制、锁外调用，避免慢回调阻塞注册以及回调中再次注册造成死锁。

## 测试

测试采用 Go 标准 `testing`：

- Resolver：权重缺失、非法、非正值回退 100；有效权重原样返回。
- Picker：验证 5:3:2 在完整周期内命中次数为 5、3、2。
- Balancer：先以权重 100/100 建立 Ready SubConn，再把同一地址更新为 10/90；断言
  SubConn 未重建，且新 picker 的完整周期分布为 10/90。
- Balancer：所有 SubConn 失败后，从 `TransientFailure` 回到 Idle/Connecting 时继续
  对快速失败请求返回原连接错误，直至 SubConn 真正 Ready。
- Resolver 状态：PUT 非 up 时删除地址，恢复 up 时重新加入。
- Registry：验证合法 PUT 触发回调、非法元数据不触发回调、回调可重入注册、compaction
  后读取当前值、永久取消停止重试，以及通道关闭后可恢复。

最终运行 `gofmt`、`go test ./...`、`go test -race ./...`、`go vet ./...` 和
`go build ./...`。

## 非目标

- 不修改服务元数据 JSON 格式。
- 不增加管理端 API。
- 不改变服务状态对应的业务动作；`stopping` 或 `down` 后是否停机仍由上层回调决定。
- 不在本次修复中重构 etcd registry 的健康检查和客户端替换机制。
