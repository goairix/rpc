# etcd 服务注册生命周期修复设计

## 背景与根因

线上曾出现同一个 RPC 服务、同一个地址对应多个正常实例。服务重启后，重复实例会在
默认 5 秒租约过期后消失，只留下新进程注册的一个实例。

问题由两个历史行为叠加产生：

1. 注册中心每 5 秒对第一个 etcd endpoint 执行一次 1 秒超时的 `Status` 探测。单次
   探测失败就创建新 client，并对所有服务再次调用 `Register`。
2. 服务 key 后来从基于地址的确定性 key 改为随机 UUID key，而 `Register` 每次调用
   都生成新的 `InstanceID`。

因此，网络抖动、etcd 短暂繁忙或 1 秒探测超时都会触发一次全新注册。重连过程只替换
`registry.kv` 指针，没有取消旧 KeepAlive、撤销旧租约或关闭旧 client。旧租约仍可能
继续续租，而 `services` 又以服务名覆盖保存最新租约，导致旧租约失去本地回收句柄。

今天增加的自身 key watch 不会创建重复 key，但当前实现会在每次重复注册时再启动一个
watch，从而放大 goroutine 和连接资源问题。

## 目标

- 同一进程生命周期内，同一服务始终使用首次注册时生成的 `InstanceID` 和 service key。
- etcd 短暂断连或租约失效后，使用同一个 key 恢复注册，不产生第二个实例。
- 每个服务最多存在一个 KeepAlive 维护循环和一个自身 key watch。
- 重复调用同一服务的 `Register` 不创建新租约、key 或 goroutine。
- `Unregister` 和 `Close` 能停止恢复循环、停止 watch，并回收当前租约和 client。
- 消除健康检查 goroutine 替换 `registry.kv` 导致的数据竞争和 client 泄漏。
- 保持公开的 `naming.Registry` 接口、服务元数据 JSON 格式和 etcd key 层级不变。

## 方案比较

### 方案一：单 client + 每服务租约恢复循环（采用）

注册中心在整个生命周期内只持有一个 etcd client，依赖 clientv3 自带的连接恢复。
每个服务维护独立的租约恢复循环；租约真正失效时，使用原 `InstanceID` 和 key 重新申请
租约并执行 Put。

该方案同时解决重复实例、旧 client 泄漏、KeepAlive 泄漏和 `kv` 指针并发替换问题。

### 方案二：保留手动 client 替换

健康探测失败后，先停止所有服务上下文、关闭旧 client，再切换新 client，并使用原 key
恢复所有服务。该方案需要协调全局 client 切换、并发注册、watch 和租约状态，锁和失败
回滚路径复杂，且重复实现 clientv3 已提供的传输层重连，不采用。

### 方案三：恢复地址型确定性 key

使用地址作为 key 可以让重复 Put 覆盖旧值，但不能解决 client、租约和 goroutine
泄漏，也会限制同地址多进程等部署方式，不采用。

## 生命周期设计

### 稳定实例身份

首次成功注册某个 `serviceName` 时生成一次 `InstanceID`，并据此生成 service key：

```text
/<namespace>/<serviceName>/<instanceID>
```

`InstanceID`、service key 和 `RegisterTime` 保存到该服务的本地运行时对象中，直到
`Unregister`、`Close` 或进程退出。租约恢复不能重新构造实例身份。

同一个 `serviceName` 已经注册时，再次调用 `Register` 直接返回成功，不创建第二套
生命周期。首次注册失败时必须移除未完成的本地状态，允许调用方重试。

### etcd client 生命周期

保留初始化阶段的 `Status` 检查，使 etcd 不可用时构造注册中心仍然返回明确错误。
初始化成功后不再运行“单次健康失败即创建新 client”的后台逻辑。

clientv3 负责连接和 endpoint 故障恢复。注册中心只在 `Close` 时关闭这一个 client，
避免指针并发替换以及遗留 client 继续续租。

### 租约建立与恢复

首次 `Register` 同步完成以下步骤，任何一步失败都返回错误：

1. 为服务创建可取消的生命周期 context。
2. Grant 新租约。
3. 使用稳定 service key 和当前元数据执行带租约 Put。
4. 启动 KeepAlive。
5. 保存当前 lease ID，并启动一个租约维护 goroutine。

租约维护 goroutine 读取 KeepAlive 响应。当通道关闭且服务未停止时：

1. 取消上一轮租约 context。
2. 使用可中断的指数退避等待。
3. 通过同一个 client 重新 Grant、Put、KeepAlive。
4. Put 仍使用原 service key 和 `InstanceID`，仅替换 lease ID。

即使旧租约仍短暂存活，同 key Put 也只会把该 key 重新绑定到新租约，不会增加实例数。
Grant 后的 Put 或 KeepAlive 失败时，应取消 context，并尽力撤销刚创建的租约。

恢复 Put 使用运行时缓存的最新 `ServiceMetadata`，保留 watch 已收到的权重、状态等外部
变更，同时保持 `InstanceID` 和 `RegisterTime` 不变。

### 自身 key watch

自身 key watch 只在首次注册成功后启动一次，并使用服务生命周期 context。由于 key
保持稳定，租约恢复不需要创建新 watch；恢复 Put 会作为普通更新事件被原 watch 处理。

watch 收到合法 PUT 后，在触发状态回调前更新服务运行时中的元数据缓存。现有的 revision
恢复、compaction 重同步和指数退避行为继续保留。

管理端修改服务 key 时仍必须保留原租约。未携带租约的普通 Put 会把 key 变为永久 key，
不属于本次注册端生命周期修复的处理范围。

### 并发与关闭

注册中心增加明确的生命周期同步，序列化同一服务的 Register、Unregister 和 Close。
每个服务运行时保存稳定身份、当前元数据、当前 lease ID、取消函数和 goroutine 状态；
可变化字段由互斥锁保护。

`Unregister` 的顺序为：

1. 从本地服务集合移除，阻止重复恢复。
2. 取消服务 context，停止 KeepAlive 和 watch。
3. 尽力撤销当前租约。
4. 等待该服务后台 goroutine 退出。

`Close` 只能执行一次。它先阻止新注册，再按上述流程停止全部服务，最后关闭唯一的 etcd
client。关闭期间产生的租约撤销错误应记录并汇总返回，但不能阻止其他服务继续清理。

## 日志与排查

注册、租约丢失、恢复成功、恢复失败和注销日志应包含：

- service name；
- instance ID；
- service key；
- 当前或新 lease ID；
- 恢复失败原因和下一次退避时间。

不再把单次 `Status` 超时记录为“需要重建 client”。线上可通过同一个 instance ID 的
lease ID 变化判断发生过租约恢复；instance ID 数量不应因此增加。

## 测试与验收

使用可注入的内部 etcd client 接口或等价测试缝隙编写单元测试，不修改公开接口。

- 首次注册只生成一个 key、租约、KeepAlive 和 watch。
- 同一服务重复 Register 不产生新的 Grant、Put、KeepAlive 或 watch。
- KeepAlive 通道关闭后会重新申请租约，但两次 Put 的 key 和元数据中的 `InstanceID`
  完全相同。
- 恢复前上一轮 context 已取消；部分失败产生的租约会被尽力撤销。
- watch 收到外部元数据后，租约恢复 Put 使用最新元数据，同时保持实例身份不变。
- Unregister 后即使 KeepAlive 通道关闭也不会再次注册，并且本地服务状态被删除。
- Close 会停止所有服务 goroutine、撤销当前租约并只关闭一次 client。
- 并发 Register、Unregister、租约恢复和 Close 不产生数据竞争或关闭已关闭通道。

最终执行：

```bash
gofmt -w naming/etcd
go test ./naming/etcd/...
go test -race ./naming/etcd/...
go test ./...
go test -race ./...
go vet ./...
go build ./...
```

验收标准是：模拟多次租约中断后，etcd 中同一进程、同一服务始终只有一个稳定 key；
所有测试和竞态检查通过。

## 非目标

- 不改变跨进程的实例身份；进程重启后仍生成新的 `InstanceID`。
- 不修改 resolver、负载均衡算法或服务治理管理端。
- 不清理其他进程遗留的历史 key；带租约 key 由 etcd 在租约到期后清理。
- 不支持运行时变更 etcd endpoint、认证信息或 TLS 配置。
