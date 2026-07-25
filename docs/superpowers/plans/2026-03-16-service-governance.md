# 服务治理（状态与权重动态响应）实现计划

> **For agentic workers:** REQUIRED: Use superpowers:subagent-driven-development (if subagents available) or superpowers:executing-plans to implement this plan. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让 RPC 框架能实时响应 etcd 管理端对服务状态（up/down/starting/stopping）和权重的变更，实现动态服务治理。

**Architecture:** 客户端 resolver 通过 etcd watch 实时感知状态和权重变更，过滤非 up 状态的服务，并通过自定义加权轮询 balancer 实现基于权重的流量分配。服务端 registry 通过 watch 自身 key 感知外部变更，通过回调机制通知上层应用做出响应（如优雅停机）。

**Tech Stack:** gRPC balancer API, etcd watch, resolver.Address attributes

---

## 文件结构

| 操作 | 文件 | 职责 |
|------|------|------|
| 修改 | `naming/etcd/resolver.go` | watch PUT 事件增加状态过滤，Address 携带权重属性 |
| 新建 | `balancer/balancer.go` | 自定义加权轮询（Smooth Weighted Round-Robin）balancer |
| 修改 | `discovery.go` | 新增 `WeightedRoundRobin` 负载均衡选项 |
| 修改 | `naming/etcd/registry.go` | 新增 watch 自身 key 监听外部变更，回调通知机制 |
| 修改 | `naming/registry.go` | Registry 接口新增 `OnStatusChange` 回调注册方法 |
| 修改 | `server.go` | 新增 `WithServerOnStatusChange` 选项，关联回调 |

---

## Chunk 1: Resolver 状态过滤与权重传递

### Task 1: 修复 resolver watch PUT 事件的状态过滤

**Files:**
- Modify: `naming/etcd/resolver.go:43-49` (watch 方法中的 PUT 处理)

**问题:** 当前 watch 的 PUT handler 收到事件后直接存入 store，不检查服务状态。管理端将服务状态改为 `down` 或 `stopping` 时，resolver 仍会将该实例加入地址列表。

- [ ] **Step 1: 修改 watch 方法中 PUT 事件处理**

在 `resolver.go` 的 `watch` 方法中，PUT 事件处理增加状态检查逻辑：

```go
case mvccpb.PUT:
    var serviceMetadata metadata.ServiceMetadata
    if err := serviceMetadata.Unmarshal(event.Kv.Value); err == nil {
        if serviceMetadata.Status != metadata.ServiceStatusUp {
            // 非 up 状态，从 store 中移除该实例
            r.store.Delete(serviceMetadata.Address)
            log.Printf("service %s status changed to %s, removed from resolver",
                serviceMetadata.ServiceName, serviceMetadata.Status)
        } else {
            log.Printf("put service: %s, address: %s, weight: %d",
                serviceMetadata.ServiceName, serviceMetadata.Address, serviceMetadata.Weight)
            r.store.Store(serviceMetadata.Address, serviceMetadata)
        }
        r.updateTargetState()
    }
```

- [ ] **Step 2: 验证编译通过**

Run: `go build ./...`

- [ ] **Step 3: Commit**

```bash
git add naming/etcd/resolver.go
git commit -m "fix: resolver watch PUT事件增加状态过滤，非up状态服务从地址列表移除"
```

---

### Task 2: resolver 地址携带权重属性

**Files:**
- Modify: `naming/etcd/resolver.go:98-105` (updateTargetState 方法)

**目标:** `updateTargetState` 构建地址列表时，将 `ServiceMetadata.Weight` 写入 `resolver.Address.BalancerAttributes`，供自定义 balancer 读取。

- [ ] **Step 1: 修改 updateTargetState 传递权重**

```go
func (r *resolver) updateTargetState() {
    var addresses []grpcResolver.Address
    r.store.Range(func(key, value any) bool {
        meta := value.(metadata.ServiceMetadata)
        addr := grpcResolver.Address{Addr: key.(string)}
        // 将权重写入 BalancerAttributes
        addr.BalancerAttributes = addr.BalancerAttributes.WithValue(
            weightAttributeKey{},
            WeightAddrInfo{Weight: meta.Weight},
        )
        addresses = append(addresses, addr)
        return true
    })
    _ = r.cc.UpdateState(grpcResolver.State{Addresses: addresses})
}
```

- [ ] **Step 2: 在 resolver.go 中定义权重属性类型**

在文件顶部（import 之后）定义：

```go
// weightAttributeKey 权重属性key
type weightAttributeKey struct{}

// WeightAddrInfo 地址权重信息
type WeightAddrInfo struct {
    Weight int
}

// GetWeightFromAddr 从地址属性中获取权重
func GetWeightFromAddr(addr grpcResolver.Address) int {
    v := addr.BalancerAttributes.Value(weightAttributeKey{})
    ai, ok := v.(WeightAddrInfo)
    if !ok || ai.Weight <= 0 {
        return 100 // 默认权重
    }
    return ai.Weight
}
```

- [ ] **Step 3: 验证编译通过**

Run: `go build ./...`

- [ ] **Step 4: Commit**

```bash
git add naming/etcd/resolver.go
git commit -m "feat: resolver地址携带权重属性，供加权balancer使用"
```

---

## Chunk 2: 加权轮询 Balancer

### Task 3: 实现自定义加权轮询 Balancer

**Files:**
- Create: `balancer/balancer.go`

**算法:** 使用平滑加权轮询（Smooth Weighted Round-Robin），与 Nginx 的加权轮询算法一致。每个地址维护 `currentWeight`，每次 Pick 时：
1. 所有地址 `currentWeight += effectiveWeight`
2. 选择 `currentWeight` 最大的地址
3. 被选中的地址 `currentWeight -= totalWeight`

这样权重为 5:3:2 的三个地址，调用序列为 A,B,A,C,A,B,A,C,B,A（均匀分散，不会连续命中同一个）。

- [ ] **Step 1: 创建 balancer/balancer.go**

```go
package balancer

import (
    "sync"

    etcdResolver "github.com/dysodeng/rpc/naming/etcd"
    "google.golang.org/grpc/balancer"
    "google.golang.org/grpc/balancer/base"
    "google.golang.org/grpc/resolver"
)

const WeightedRoundRobinName = "weighted_round_robin"

func init() {
    balancer.Register(newBuilder())
}

func newBuilder() balancer.Builder {
    return base.NewBalancerBuilder(
        WeightedRoundRobinName,
        &weightedPickerBuilder{},
        base.Config{HealthCheck: true},
    )
}

type weightedPickerBuilder struct{}

func (b *weightedPickerBuilder) Build(info base.PickerBuildInfo) balancer.Picker {
    if len(info.ReadySCs) == 0 {
        return base.NewErrPicker(balancer.ErrNoSubConnAvailable)
    }

    var items []*weightedItem
    for sc, scInfo := range info.ReadySCs {
        weight := etcdResolver.GetWeightFromAddr(scInfo.Address)
        items = append(items, &weightedItem{
            sc:              sc,
            weight:          weight,
            effectiveWeight: weight,
            currentWeight:   0,
        })
    }

    return &weightedPicker{items: items}
}

type weightedItem struct {
    sc              balancer.SubConn
    weight          int
    effectiveWeight int
    currentWeight   int
}

type weightedPicker struct {
    mu    sync.Mutex
    items []*weightedItem
}

func (p *weightedPicker) Pick(balancer.PickInfo) (balancer.PickResult, error) {
    p.mu.Lock()
    defer p.mu.Unlock()

    if len(p.items) == 0 {
        return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
    }

    // 平滑加权轮询
    totalWeight := 0
    var selected *weightedItem
    for _, item := range p.items {
        totalWeight += item.effectiveWeight
        item.currentWeight += item.effectiveWeight
        if selected == nil || item.currentWeight > selected.currentWeight {
            selected = item
        }
    }

    selected.currentWeight -= totalWeight
    return balancer.PickResult{SubConn: selected.sc}, nil
}
```

- [ ] **Step 2: 验证编译通过**

Run: `go build ./...`

- [ ] **Step 3: Commit**

```bash
git add balancer/balancer.go
git commit -m "feat: 实现平滑加权轮询balancer（Smooth Weighted Round-Robin）"
```

---

### Task 4: 集成加权轮询到服务发现

**Files:**
- Modify: `discovery.go:85-88` (ServiceDiscoveryLB 常量)
- Modify: `discovery.go:63-69` (ServiceConn 中 LB 配置)

- [ ] **Step 1: 新增 WeightedRoundRobin LB 常量**

```go
const (
    PickFirst            ServiceDiscoveryLB = "pick_first"
    RoundRobin           ServiceDiscoveryLB = "round_robin"
    WeightedRoundRobin   ServiceDiscoveryLB = "weighted_round_robin"
)
```

- [ ] **Step 2: 在 discovery.go 的 import 中引入 balancer 包（触发 init 注册）**

```go
import (
    // ...
    _ "github.com/dysodeng/rpc/balancer" // 注册 weighted_round_robin balancer
)
```

- [ ] **Step 3: 修改 ServiceConn 的 LB switch，加入 WeightedRoundRobin**

```go
switch options.lb {
case RoundRobin, PickFirst, WeightedRoundRobin:
    options.grpcDialOptions = append(
        options.grpcDialOptions,
        grpc.WithDefaultServiceConfig(fmt.Sprintf(`{"loadBalancingConfig":[{"%s":{}}]}`, options.lb)),
    )
}
```

- [ ] **Step 4: 验证编译通过**

Run: `go build ./...`

- [ ] **Step 5: Commit**

```bash
git add discovery.go balancer/balancer.go
git commit -m "feat: 集成加权轮询balancer到服务发现，新增WeightedRoundRobin选项"
```

---

## Chunk 3: 服务端状态变更感知

### Task 5: Registry 接口扩展与回调机制

**Files:**
- Modify: `naming/registry.go`
- Modify: `naming/etcd/registry.go`

**目标:** 服务端 registry 在注册服务后，watch 自己的 etcd key。当管理端修改了 status 或 weight，通过回调通知上层应用。

- [ ] **Step 1: 定义状态变更回调类型（在 naming/registry.go）**

```go
// StatusChangeCallback 服务状态变更回调
// oldMeta 为变更前的元数据（可能为 nil，表示首次），newMeta 为变更后的元数据
type StatusChangeCallback func(newMeta metadata.ServiceMetadata)

// Registry 服务注册
type Registry interface {
    Register(serviceName string, meta metadata.ServiceRegisterMetadata) error
    Unregister(serviceName string) error
    Close() error
    // OnStatusChange 注册服务状态变更回调
    OnStatusChange(callback StatusChangeCallback)
}
```

- [ ] **Step 2: etcd registry 增加回调字段和 OnStatusChange 实现**

在 `naming/etcd/registry.go` 的 etcd 结构体新增字段：

```go
type etcd struct {
    // ... 现有字段
    statusChangeCallbacks []naming.StatusChangeCallback
    callbackMu            sync.RWMutex
}
```

实现方法：

```go
func (registry *etcd) OnStatusChange(callback naming.StatusChangeCallback) {
    registry.callbackMu.Lock()
    defer registry.callbackMu.Unlock()
    registry.statusChangeCallbacks = append(registry.statusChangeCallbacks, callback)
}

func (registry *etcd) notifyStatusChange(meta metadata.ServiceMetadata) {
    registry.callbackMu.RLock()
    defer registry.callbackMu.RUnlock()
    for _, cb := range registry.statusChangeCallbacks {
        cb(meta)
    }
}
```

- [ ] **Step 3: Commit**

```bash
git add naming/registry.go naming/etcd/registry.go
git commit -m "feat: Registry接口新增OnStatusChange回调注册方法"
```

---

### Task 6: Registry 注册服务后 watch 自身 key

**Files:**
- Modify: `naming/etcd/registry.go` (Register 方法)

**目标:** 每次 `Register` 成功后，启动 goroutine watch 该服务的 etcd key。当检测到外部变更（status 或 weight 变化），触发回调。

- [ ] **Step 1: 在 Register 方法末尾添加 watch 逻辑**

在 `Register` 方法的 `registry.services.Store(...)` 之后、`return nil` 之前，添加：

```go
// watch 自身 key，感知管理端的状态/权重变更
go func() {
    watchCh := registry.kv.Watch(context.Background(), serviceKey, clientv3.WithPrev())
    for {
        select {
        case <-registry.stopCh:
            return
        case watchResp, ok := <-watchCh:
            if !ok {
                return
            }
            for _, event := range watchResp.Events {
                if event.Type == clientv3.EventTypePut {
                    var newMeta metadata.ServiceMetadata
                    if err := newMeta.Unmarshal(event.Kv.Value); err != nil {
                        log.Printf("watch self key unmarshal error: %v", err)
                        continue
                    }
                    log.Printf("service %s external change detected: status=%s, weight=%d",
                        newMeta.ServiceName, newMeta.Status, newMeta.Weight)
                    registry.notifyStatusChange(newMeta)
                }
            }
        }
    }
}()
```

- [ ] **Step 2: 验证编译通过**

Run: `go build ./...`

- [ ] **Step 3: Commit**

```bash
git add naming/etcd/registry.go
git commit -m "feat: 服务注册后watch自身key，感知管理端状态/权重变更并回调通知"
```

---

### Task 7: Server 层集成状态变更回调

**Files:**
- Modify: `server.go`

**目标:** Server 提供 `WithServerOnStatusChange` 选项，用户可注册回调处理状态变更（如收到 `stopping` 状态时触发优雅停机）。

- [ ] **Step 1: 在 serverOption 新增回调字段**

```go
type serverOption struct {
    grpcServerOptions     []grpc.ServerOption
    withLimiter           bool
    rateLimiter           limiter.RateLimiter
    statusChangeCallbacks []naming.StatusChangeCallback
}
```

- [ ] **Step 2: 新增 WithServerOnStatusChange 选项函数**

```go
// WithServerOnStatusChange 注册服务状态变更回调
// 当管理端修改服务状态或权重时触发回调
func WithServerOnStatusChange(callback naming.StatusChangeCallback) ServerOption {
    return func(s *serverOption) {
        s.statusChangeCallbacks = append(s.statusChangeCallbacks, callback)
    }
}
```

- [ ] **Step 3: 在 NewServer 中将回调注册到 registry**

在 `NewServer` 函数中，创建 server 之后、return 之前添加：

```go
// 注册状态变更回调
for _, cb := range options.statusChangeCallbacks {
    registry.OnStatusChange(cb)
}
```

- [ ] **Step 4: 在 server.go 的 import 中引入 naming 包**

```go
import (
    // ... 现有 import
    "github.com/dysodeng/rpc/naming"
)
```

- [ ] **Step 5: 验证编译通过**

Run: `go build ./...`

- [ ] **Step 6: Commit**

```bash
git add server.go
git commit -m "feat: Server新增WithServerOnStatusChange选项，支持服务治理回调"
```

---

## 使用示例

### 客户端使用加权负载均衡

```go
conn, err := discovery.ServiceConn("user-service",
    rpc.WithServiceDiscoveryLB(rpc.WeightedRoundRobin),
    rpc.WithServiceDiscoveryBreaker(breaker.NewCircuitBreaker()),
)
```

### 服务端响应状态变更

```go
srv := rpc.NewServer(conf, registry,
    rpc.WithServerOnStatusChange(func(meta metadata.ServiceMetadata) {
        switch meta.Status {
        case metadata.ServiceStatusStopping:
            log.Println("received stopping signal, initiating graceful shutdown...")
            srv.Stop()
        case metadata.ServiceStatusDown:
            log.Println("service marked as down")
            srv.Stop()
        }
        log.Printf("service weight updated to: %d", meta.Weight)
    }),
)
```

### 管理端操作 etcd

```bash
# 将服务设为 stopping 状态
etcdctl put /myapp/user-service/<instance-id> \
  '{"service_name":"user-service","status":"stopping","weight":100,...}'

# 调整权重为 50
etcdctl put /myapp/user-service/<instance-id> \
  '{"service_name":"user-service","status":"up","weight":50,...}'
```
