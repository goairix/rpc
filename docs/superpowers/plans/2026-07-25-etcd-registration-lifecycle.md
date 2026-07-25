# etcd Registration Lifecycle Fix Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 让同一进程中的同一 RPC 服务在 etcd 断连和租约恢复期间始终复用一个 InstanceID/key，并完整回收 KeepAlive、watch、租约和 client。

**Architecture:** 注册中心整个生命周期只使用一个 clientv3 client，删除单次健康探测失败后替换 client 的机制。每个服务创建一个稳定身份和一个租约监督循环；KeepAlive 真正结束后，监督循环通过同一个 key 重新申请租约。服务级 context 同时约束租约与自身 key watch，Register、Unregister、Close 由生命周期锁串行化。

**Tech Stack:** Go 1.23、etcd clientv3 v3.5.21、标准库 `context`/`sync`/`errors`/`testing`

---

## 文件结构

- Modify: `naming/etcd/registry.go`
  - 保留构造函数、公开 Registry 方法、watch/回调和 RegistryOption。
  - 删除健康检查替换 client 的 goroutine。
  - 让 watch 使用服务级 context，并更新对应实例的元数据缓存。
- Create: `naming/etcd/registration.go`
  - 定义窄 `registryClient` 接口。
  - 定义服务运行时对象。
  - 实现首次租约建立、KeepAlive 监督、同 key 恢复、撤销和停止。
- Modify: `naming/etcd/registry_test.go`
  - 把现有 watch 测试切换为显式 context。
  - 验证 watch 更新实例缓存且可由服务注销停止。
- Create: `naming/etcd/registration_test.go`
  - 提供线程安全 fake client。
  - 覆盖幂等注册、稳定身份恢复、失败清理、注销和关闭。

### Task 1: 建立可测试的 client 边界

**Files:**
- Create: `naming/etcd/registration.go`
- Create: `naming/etcd/registration_test.go`
- Modify: `naming/etcd/registry.go:20-36`

- [ ] **Step 1: 运行现有基线测试**

Run:

```bash
go test ./naming/etcd/...
go test -race ./naming/etcd/...
```

Expected: 两条命令均 PASS。

- [ ] **Step 2: 在测试文件中加入 fake client 编译断言**

创建 `naming/etcd/registration_test.go`，加入线程安全 fake 的骨架和接口断言：

```go
package etcd

import (
	"context"
	"sync"

	"go.etcd.io/etcd/api/v3/etcdserverpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type putRecord struct {
	key   string
	value string
}

type fakeRegistryClient struct {
	mu sync.Mutex

	nextLeaseID clientv3.LeaseID
	grants      int
	puts        []putRecord
	keepAlives  map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse
	revokes     []clientv3.LeaseID
	watches     int
	watchCh     chan clientv3.WatchResponse
	closes      int
}

func newFakeRegistryClient() *fakeRegistryClient {
	return &fakeRegistryClient{
		nextLeaseID: 1,
		keepAlives:  make(map[clientv3.LeaseID]chan *clientv3.LeaseKeepAliveResponse),
		watchCh:     make(chan clientv3.WatchResponse, 8),
	}
}

func (f *fakeRegistryClient) Grant(
	context.Context,
	int64,
) (*clientv3.LeaseGrantResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	id := f.nextLeaseID
	f.nextLeaseID++
	f.grants++
	f.keepAlives[id] = make(chan *clientv3.LeaseKeepAliveResponse, 8)
	return &clientv3.LeaseGrantResponse{ID: id}, nil
}

func (f *fakeRegistryClient) Put(
	_ context.Context,
	key string,
	value string,
	_ ...clientv3.OpOption,
) (*clientv3.PutResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.puts = append(f.puts, putRecord{key: key, value: value})
	return &clientv3.PutResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: int64(len(f.puts))},
	}, nil
}

func (f *fakeRegistryClient) KeepAlive(
	_ context.Context,
	id clientv3.LeaseID,
) (<-chan *clientv3.LeaseKeepAliveResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.keepAlives[id], nil
}

func (f *fakeRegistryClient) Revoke(
	_ context.Context,
	id clientv3.LeaseID,
) (*clientv3.LeaseRevokeResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.revokes = append(f.revokes, id)
	return &clientv3.LeaseRevokeResponse{}, nil
}

func (f *fakeRegistryClient) Watch(
	context.Context,
	string,
	...clientv3.OpOption,
) clientv3.WatchChan {
	f.mu.Lock()
	f.watches++
	f.mu.Unlock()
	return f.watchCh
}

func (f *fakeRegistryClient) Get(
	context.Context,
	string,
	...clientv3.OpOption,
) (*clientv3.GetResponse, error) {
	return &clientv3.GetResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: 1},
	}, nil
}

func (f *fakeRegistryClient) Close() error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.closes++
	return nil
}

func (f *fakeRegistryClient) closeKeepAlives() {
	f.mu.Lock()
	channels := make([]chan *clientv3.LeaseKeepAliveResponse, 0, len(f.keepAlives))
	for id, ch := range f.keepAlives {
		channels = append(channels, ch)
		delete(f.keepAlives, id)
	}
	f.mu.Unlock()
	for _, ch := range channels {
		close(ch)
	}
}

var _ registryClient = (*fakeRegistryClient)(nil)
```

- [ ] **Step 3: 运行测试，确认测试边界尚不存在**

Run:

```bash
go test ./naming/etcd/...
```

Expected: FAIL，错误包含 `undefined: registryClient`。

- [ ] **Step 4: 定义窄接口并替换具体 client 字段**

在 `naming/etcd/registration.go` 定义：

```go
package etcd

import (
	"context"

	clientv3 "go.etcd.io/etcd/client/v3"
)

type registryClient interface {
	Grant(context.Context, int64) (*clientv3.LeaseGrantResponse, error)
	Put(context.Context, string, string, ...clientv3.OpOption) (*clientv3.PutResponse, error)
	KeepAlive(
		context.Context,
		clientv3.LeaseID,
	) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Revoke(context.Context, clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error)
	Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error)
	Close() error
}
```

在 `naming/etcd/registry.go` 中把：

```go
kv *clientv3.Client
```

改为：

```go
client registryClient
```

构造函数仍使用具体 `*clientv3.Client` 完成初始 `Status` 检查，检查成功后执行：

```go
etcdRegistry.client = cli
```

把 `registry.kv` 的 KV、Lease 和 Watch 调用机械替换为 `registry.client`。本任务不改变
现有注册和重连行为。

- [ ] **Step 5: 运行测试确认接口重构不改变行为**

Run:

```bash
gofmt -w naming/etcd/registration.go naming/etcd/registration_test.go naming/etcd/registry.go
go test ./naming/etcd/...
go test -race ./naming/etcd/...
```

Expected: PASS。

- [ ] **Step 6: 提交测试边界重构**

```bash
git add naming/etcd/registry.go naming/etcd/registration.go naming/etcd/registration_test.go
git commit -m "refactor: 抽象etcd注册客户端边界"
```

### Task 2: 固定实例身份并让 Register 幂等

**Files:**
- Modify: `naming/etcd/registration.go`
- Modify: `naming/etcd/registration_test.go`
- Modify: `naming/etcd/registry.go:22-42,151-213`

- [ ] **Step 1: 写入重复注册失败测试**

在 `registration_test.go` 增加测试辅助方法和用例：

```go
func newTestRegistry(client registryClient) *etcd {
	return &etcd{
		serviceAddress: "10.0.6.131:3000",
		namespace:      "grpc",
		lease:          5,
		dialTimeout:    time.Second,
		client:         client,
		stopCh:         make(chan struct{}),
	}
}

func TestRegisterSameServiceIsIdempotent(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{
		ServiceName: "observability.TraceIngestionService",
		Version:     "v1.0.0",
	}

	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}
	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}

	client.mu.Lock()
	grants, puts := client.grants, len(client.puts)
	client.mu.Unlock()
	if grants != 1 || puts != 1 {
		t.Fatalf("grants = %d, puts = %d; want 1, 1", grants, puts)
	}

	client.closeKeepAlives()
	close(registry.stopCh)
}
```

测试文件 imports 增加 `testing`、`time` 和项目的 `metadata` 包。

- [ ] **Step 2: 运行测试，确认当前重复注册创建两套资源**

Run:

```bash
go test ./naming/etcd/... -run TestRegisterSameServiceIsIdempotent -count=1
```

Expected: FAIL，`grants = 2, puts = 2; want 1, 1`。

- [ ] **Step 3: 定义稳定服务运行时**

在 `registration.go` 增加：

```go
type serviceRegistryInstance struct {
	serviceName string
	serviceKey  string
	instanceID  string
	registerMeta metadata.ServiceRegisterMetadata

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	mu            sync.RWMutex
	metadata      metadata.ServiceMetadata
	leaseID       clientv3.LeaseID
	leaseCancel   context.CancelFunc
}

func newServiceRegistryInstance(
	parent context.Context,
	namespace string,
	serviceAddress string,
	serviceName string,
	meta metadata.ServiceRegisterMetadata,
) *serviceRegistryInstance {
	ctx, cancel := context.WithCancel(parent)
	instanceID := uuid.New().String()
	serviceMetadata := metadata.ServiceMetadata{
		ServiceName:  serviceName,
		Version:      meta.Version,
		Address:      serviceAddress,
		Env:          meta.Env,
		Weight:       100,
		Tags:         append([]string(nil), meta.Tags...),
		Status:       metadata.ServiceStatusUp,
		RegisterTime: time.Now().Unix(),
		InstanceID:   instanceID,
		Properties:   make(map[string]string),
	}
	return &serviceRegistryInstance{
		serviceName: serviceName,
		serviceKey:  fmt.Sprintf("/%s/%s/%s", namespace, serviceName, instanceID),
		instanceID:  instanceID,
		registerMeta: meta,
		ctx:         ctx,
		cancel:      cancel,
		metadata:    serviceMetadata,
	}
}

func (instance *serviceRegistryInstance) metadataBytes() ([]byte, error) {
	instance.mu.RLock()
	defer instance.mu.RUnlock()
	return json.Marshal(instance.metadata)
}

func (instance *serviceRegistryInstance) currentLease() clientv3.LeaseID {
	instance.mu.RLock()
	defer instance.mu.RUnlock()
	return instance.leaseID
}

func (instance *serviceRegistryInstance) replaceLease(
	leaseID clientv3.LeaseID,
	cancel context.CancelFunc,
) {
	instance.mu.Lock()
	previousCancel := instance.leaseCancel
	instance.leaseID = leaseID
	instance.leaseCancel = cancel
	instance.mu.Unlock()
	if previousCancel != nil {
		previousCancel()
	}
}

func (registry *etcd) establishLease(
	instance *serviceRegistryInstance,
) (<-chan *clientv3.LeaseKeepAliveResponse, int64, error) {
	leaseCtx, leaseCancel := context.WithCancel(instance.ctx)
	grant, err := registry.client.Grant(leaseCtx, registry.lease)
	if err != nil {
		leaseCancel()
		return nil, 0, err
	}
	value, err := instance.metadataBytes()
	if err != nil {
		leaseCancel()
		return nil, 0, err
	}
	put, err := registry.client.Put(
		leaseCtx,
		instance.serviceKey,
		string(value),
		clientv3.WithLease(grant.ID),
	)
	if err != nil {
		leaseCancel()
		return nil, 0, err
	}
	keepAlive, err := registry.client.KeepAlive(leaseCtx, grant.ID)
	if err != nil {
		leaseCancel()
		return nil, 0, err
	}
	instance.replaceLease(grant.ID, leaseCancel)
	return keepAlive, put.Header.Revision, nil
}
```

imports 使用 `context`、`encoding/json`、`fmt`、`sync`、`time`、项目 `metadata`、
`github.com/google/uuid` 和 clientv3。

在 `etcd` 中加入显式生命周期状态；`sync.Map` 继续保存
`*serviceRegistryInstance`，所有增删操作由 `lifecycleMu` 串行化：

```go
client registryClient

lifecycleMu sync.Mutex
services    sync.Map
ctx         context.Context
cancel      context.CancelFunc
closed      bool
closeOnce   sync.Once
closeErr    error
```

构造函数创建根 context：

```go
registryCtx, registryCancel := context.WithCancel(context.Background())
etcdRegistry.ctx = registryCtx
etcdRegistry.cancel = registryCancel
```

同一步把测试辅助方法升级为：

```go
func newTestRegistry(client registryClient) *etcd {
	ctx, cancel := context.WithCancel(context.Background())
	return &etcd{
		serviceAddress: "10.0.6.131:3000",
		namespace:      "grpc",
		lease:          5,
		dialTimeout:    time.Second,
		client:         client,
		ctx:            ctx,
		cancel:         cancel,
		stopCh:         make(chan struct{}),
	}
}
```

- [ ] **Step 4: 用稳定对象重写首次 Register**

`Register` 持有 `lifecycleMu`，在已关闭时返回 `errRegistryClosed`，已存在同名服务时直接
返回 nil。首次注册创建 `serviceRegistryInstance`，调用下一任务将扩展的
`establishLease`，成功后放入 map：

```go
var errRegistryClosed = stderrors.New("etcd registry is closed")

func (registry *etcd) Register(
	serviceName string,
	meta metadata.ServiceRegisterMetadata,
) error {
	registry.lifecycleMu.Lock()
	defer registry.lifecycleMu.Unlock()

	if registry.closed {
		return errRegistryClosed
	}
	if _, exists := registry.services.Load(serviceName); exists {
		return nil
	}

	instance := newServiceRegistryInstance(
		registry.ctx,
		registry.namespace,
		registry.serviceAddress,
		serviceName,
		meta,
	)
	leaseCh, revision, err := registry.establishLease(instance)
	if err != nil {
		instance.cancel()
		return err
	}
	registry.services.Store(serviceName, instance)
	registry.startInstance(instance, leaseCh, revision)
	return nil
}
```

本任务先实现最小 `establishLease`：Grant、稳定 key Put、KeepAlive，并通过
`replaceLease` 保存 lease ID 和取消函数。`startInstance` 先以可退出的消费循环保持
当前行为：

```go
func (registry *etcd) startInstance(
	instance *serviceRegistryInstance,
	keepAlive <-chan *clientv3.LeaseKeepAliveResponse,
	revision int64,
) {
	instance.wg.Add(1)
	go func() {
		defer instance.wg.Done()
		for {
			select {
			case <-instance.ctx.Done():
				return
			case _, ok := <-keepAlive:
				if !ok {
					return
				}
			}
		}
	}()
	go registry.watchServiceKey(instance.serviceKey, revision+1)
}
```

下一任务把消费循环升级为自动恢复。健康检查 goroutine中读取 `services` 的类型断言同步改为
`value.(*serviceRegistryInstance)`，并从 `instance.registerMeta` 取得原始注册参数。
现有 `Unregister` 从实例的 `currentLease()` 取得 lease ID，保证该中间提交可编译。
`registry.go` 将标准库 errors 导入为 `stderrors`，将 `github.com/pkg/errors` 导入为
`pkgerrors`；构造函数继续使用 `pkgerrors.Wrap`。
删除 `registry.go` 中旧的 `serviceRegistryInstance` 定义以及已经移动到
`registration.go` 的 `encoding/json`、`fmt`、`uuid` imports。首次注册成功后记录：

```go
log.Printf(
	"register gRPC service: service=%s instance=%s key=%s lease=%d",
	instance.serviceName,
	instance.instanceID,
	instance.serviceKey,
	instance.currentLease(),
)
```

- [ ] **Step 5: 运行幂等和全包测试**

Run:

```bash
gofmt -w naming/etcd/registration.go naming/etcd/registration_test.go naming/etcd/registry.go
go test ./naming/etcd/... -run TestRegisterSameServiceIsIdempotent -count=1
go test ./naming/etcd/...
```

Expected: PASS。

- [ ] **Step 6: 提交稳定身份和幂等注册**

```bash
git add naming/etcd/registry.go naming/etcd/registration.go naming/etcd/registration_test.go
git commit -m "fix: 固定etcd服务实例身份"
```

### Task 3: KeepAlive 结束后使用同一个 key 恢复租约

**Files:**
- Modify: `naming/etcd/registration.go`
- Modify: `naming/etcd/registration_test.go`

- [ ] **Step 1: 写入租约中断回归测试**

给 fake 增加快照和关闭指定租约的方法：

```go
func (f *fakeRegistryClient) snapshotPuts() []putRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]putRecord(nil), f.puts...)
}

func (f *fakeRegistryClient) expireLease(id clientv3.LeaseID) {
	f.mu.Lock()
	ch := f.keepAlives[id]
	delete(f.keepAlives, id)
	f.mu.Unlock()
	close(ch)
}

func waitFor(t *testing.T, condition func() bool) {
	t.Helper()
	deadline := time.Now().Add(time.Second)
	for time.Now().Before(deadline) {
		if condition() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("condition was not satisfied before timeout")
}
```

增加回归测试：

```go
func TestLeaseRecoveryKeepsServiceKeyAndInstanceID(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{ServiceName: "trace", Version: "v1.0.0"}

	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}
	client.expireLease(1)
	waitFor(t, func() bool { return len(client.snapshotPuts()) == 2 })

	puts := client.snapshotPuts()
	if puts[0].key != puts[1].key {
		t.Fatalf("service key changed from %q to %q", puts[0].key, puts[1].key)
	}
	var first, second metadata.ServiceMetadata
	if err := json.Unmarshal([]byte(puts[0].value), &first); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal([]byte(puts[1].value), &second); err != nil {
		t.Fatal(err)
	}
	if first.InstanceID != second.InstanceID || first.RegisterTime != second.RegisterTime {
		t.Fatalf("instance identity changed: first=%+v second=%+v", first, second)
	}

	registry.Unregister(meta.ServiceName)
}
```

- [ ] **Step 2: 运行测试，确认 KeepAlive 结束后没有恢复**

Run:

```bash
go test ./naming/etcd/... -run TestLeaseRecoveryKeepsServiceKeyAndInstanceID -count=1
```

Expected: FAIL，超时信息为 `condition was not satisfied before timeout`。

- [ ] **Step 3: 写入部分失败撤销租约测试**

fake 增加 `putErr error`，`Put` 在该值非 nil 时返回错误。增加：

```go
func (f *fakeRegistryClient) Put(
	_ context.Context,
	key string,
	value string,
	_ ...clientv3.OpOption,
) (*clientv3.PutResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.putErr != nil {
		return nil, f.putErr
	}
	f.puts = append(f.puts, putRecord{key: key, value: value})
	return &clientv3.PutResponse{
		Header: &etcdserverpb.ResponseHeader{Revision: int64(len(f.puts))},
	}, nil
}

func TestRegisterRevokesGrantedLeaseWhenPutFails(t *testing.T) {
	client := newFakeRegistryClient()
	client.putErr = errors.New("put failed")
	registry := newTestRegistry(client)

	err := registry.Register("trace", metadata.ServiceRegisterMetadata{ServiceName: "trace"})
	if !errors.Is(err, client.putErr) {
		t.Fatalf("Register error = %v, want %v", err, client.putErr)
	}

	client.mu.Lock()
	defer client.mu.Unlock()
	if len(client.revokes) != 1 || client.revokes[0] != 1 {
		t.Fatalf("revoked leases = %v, want [1]", client.revokes)
	}
}
```

- [ ] **Step 4: 运行失败清理测试，确认已授予租约没有被撤销**

Run:

```bash
go test ./naming/etcd/... -run TestRegisterRevokesGrantedLeaseWhenPutFails -count=1
```

Expected: FAIL，`revoked leases = [], want [1]`。

- [ ] **Step 5: 实现租约建立、失败清理和恢复循环**

在 `registration.go` 增加重试常量，并将现有 `establishLease` 替换为带清理的版本：

```go
const (
	leaseRetryInitialDelay = 100 * time.Millisecond
	leaseRetryMaxDelay     = 5 * time.Second
)

func (registry *etcd) establishLease(
	instance *serviceRegistryInstance,
) (<-chan *clientv3.LeaseKeepAliveResponse, int64, error) {
	leaseCtx, leaseCancel := context.WithCancel(instance.ctx)
	grant, err := registry.client.Grant(leaseCtx, registry.lease)
	if err != nil {
		leaseCancel()
		return nil, 0, err
	}

	cleanup := func() {
		leaseCancel()
		ctx, cancel := context.WithTimeout(context.Background(), registry.dialTimeout)
		defer cancel()
		_, _ = registry.client.Revoke(ctx, grant.ID)
	}

	value, err := instance.metadataBytes()
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	put, err := registry.client.Put(
		leaseCtx,
		instance.serviceKey,
		string(value),
		clientv3.WithLease(grant.ID),
	)
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	keepAlive, err := registry.client.KeepAlive(leaseCtx, grant.ID)
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	if instance.ctx.Err() != nil {
		cleanup()
		return nil, 0, instance.ctx.Err()
	}

	instance.replaceLease(grant.ID, leaseCancel)
	return keepAlive, put.Header.Revision, nil
}

func (instance *serviceRegistryInstance) cancelCurrentLease() {
	instance.mu.RLock()
	cancel := instance.leaseCancel
	instance.mu.RUnlock()
	if cancel != nil {
		cancel()
	}
}

func nextLeaseRetryDelay(current time.Duration) time.Duration {
	next := current * 2
	if next > leaseRetryMaxDelay {
		return leaseRetryMaxDelay
	}
	return next
}
```

把 KeepAlive 消费 goroutine 改为监督循环：

```go
func (registry *etcd) maintainLease(
	instance *serviceRegistryInstance,
	keepAlive <-chan *clientv3.LeaseKeepAliveResponse,
) {
	defer instance.wg.Done()
	retryDelay := leaseRetryInitialDelay

	for {
		select {
		case <-instance.ctx.Done():
			return
		case _, ok := <-keepAlive:
			if ok {
				retryDelay = leaseRetryInitialDelay
				continue
			}
		}
		instance.cancelCurrentLease()
		log.Printf(
			"etcd service lease lost: service=%s instance=%s key=%s",
			instance.serviceName,
			instance.instanceID,
			instance.serviceKey,
		)

		for {
			timer := time.NewTimer(retryDelay)
			select {
			case <-instance.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			nextKeepAlive, _, err := registry.establishLease(instance)
			if err == nil {
				keepAlive = nextKeepAlive
				retryDelay = leaseRetryInitialDelay
				log.Printf(
					"restore etcd service lease successfully: service=%s instance=%s key=%s lease=%d",
					instance.serviceName,
					instance.instanceID,
					instance.serviceKey,
					instance.currentLease(),
				)
				break
			}
			if instance.ctx.Err() != nil {
				return
			}
			log.Printf(
				"restore etcd service lease failed: service=%s instance=%s key=%s error=%v retry=%s",
				instance.serviceName,
				instance.instanceID,
				instance.serviceKey,
				err,
				retryDelay,
			)
			retryDelay = nextLeaseRetryDelay(retryDelay)
		}
	}
}
```

`startInstance` 对 `instance.wg` 加一并启动该方法。恢复成功日志包含 service、instance、
key 和 lease ID。

- [ ] **Step 6: 运行恢复和失败清理测试**

Run:

```bash
gofmt -w naming/etcd/registration.go naming/etcd/registration_test.go
go test ./naming/etcd/... -run 'TestLeaseRecovery|TestRegisterRevokes' -count=1
go test -race ./naming/etcd/... -run 'TestLeaseRecovery|TestRegisterRevokes' -count=1
```

Expected: PASS。

- [ ] **Step 7: 提交同 key 租约恢复**

```bash
git add naming/etcd/registration.go naming/etcd/registration_test.go
git commit -m "fix: 使用稳定key恢复etcd租约"
```

### Task 4: 让 watch 绑定服务生命周期并缓存最新元数据

**Files:**
- Modify: `naming/etcd/registry.go:215-409`
- Modify: `naming/etcd/registry_test.go`
- Modify: `naming/etcd/registration.go`
- Modify: `naming/etcd/registration_test.go`

- [ ] **Step 1: 写入 watch 缓存与单实例测试**

在 `registration_test.go` 增加：

```go
func TestLeaseRecoveryUsesLatestWatchedMetadataWithoutStartingSecondWatch(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{ServiceName: "trace", Version: "v1.0.0"}
	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}

	updated := metadata.ServiceMetadata{
		ServiceName:  "trace",
		Version:      "v1.0.0",
		Address:      "10.0.6.131:3000",
		Weight:       35,
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 1,
		InstanceID:   "ignored-by-cache-update",
	}
	client.watchCh <- watchResponse(t, 2, updated)
	waitFor(t, func() bool {
		value, ok := registry.services.Load("trace")
		if !ok {
			return false
		}
		instance := value.(*serviceRegistryInstance)
		instance.mu.RLock()
		defer instance.mu.RUnlock()
		return instance.metadata.Weight == 35
	})

	client.expireLease(1)
	waitFor(t, func() bool { return len(client.snapshotPuts()) == 2 })
	puts := client.snapshotPuts()
	var recovered metadata.ServiceMetadata
	if err := json.Unmarshal([]byte(puts[1].value), &recovered); err != nil {
		t.Fatal(err)
	}
	if recovered.Weight != 35 {
		t.Fatalf("recovered weight = %d, want 35", recovered.Weight)
	}
	if recovered.InstanceID == updated.InstanceID {
		t.Fatal("watch update replaced the stable instance ID")
	}

	client.mu.Lock()
	watches := client.watches
	client.mu.Unlock()
	if watches != 1 {
		t.Fatalf("watch calls = %d, want 1", watches)
	}
	registry.Unregister("trace")
}
```

- [ ] **Step 2: 运行测试，确认外部元数据未进入恢复缓存**

Run:

```bash
go test ./naming/etcd/... -run TestLeaseRecoveryUsesLatestWatchedMetadata -count=1
```

Expected: FAIL，恢复后的 weight 仍为 100，或服务 watch 未使用实例上下文。

- [ ] **Step 3: 把 watch 改为服务级 context**

修改签名：

```go
func (registry *etcd) watchServiceKey(
	ctx context.Context,
	instance *serviceRegistryInstance,
	revision int64,
)

func (registry *etcd) watchServiceKeyWith(
	ctx context.Context,
	instance *serviceRegistryInstance,
	nextRevision int64,
	watch watchFactory,
	get getFactory,
)
```

所有 `stopCh` select 改为：

```go
case <-ctx.Done():
	return
```

watch 和 resync 处理事件时传入实例：

```go
registry.handleWatchEvents(instance, response.Events)

func (registry *etcd) resyncServiceKey(
	ctx context.Context,
	instance *serviceRegistryInstance,
	serviceKey string,
	get getFactory,
) (int64, bool)
```

`handleWatchEvents` 解析合法 PUT 后，保留本进程身份字段并更新缓存：

```go
func (registry *etcd) handleWatchEvents(
	instance *serviceRegistryInstance,
	events []*clientv3.Event,
) {
	for _, event := range events {
		if event.Type != mvccpb.PUT {
			continue
		}
		var newMeta metadata.ServiceMetadata
		if err := newMeta.Unmarshal(event.Kv.Value); err != nil {
			log.Printf("watch self key unmarshal error: %v", err)
			continue
		}

		instance.mu.Lock()
		newMeta.InstanceID = instance.metadata.InstanceID
		newMeta.RegisterTime = instance.metadata.RegisterTime
		newMeta.ServiceName = instance.metadata.ServiceName
		newMeta.Address = instance.metadata.Address
		instance.metadata = newMeta
		instance.mu.Unlock()
		registry.notifyStatusChange(newMeta)
	}
}
```

`startInstance` 只启动一次 watch：

```go
instance.wg.Add(2)
go registry.maintainLease(instance, keepAlive)
go func() {
	defer instance.wg.Done()
	registry.watchServiceKey(instance.ctx, instance, revision+1)
}()
```

- [ ] **Step 4: 更新现有 watch 单元测试**

每个现有 watch 测试创建：

```go
ctx, cancel := context.WithCancel(context.Background())
defer cancel()
instance := newServiceRegistryInstance(
	ctx,
	"grpc",
	"10.0.0.1:3000",
	"users",
	metadata.ServiceRegisterMetadata{ServiceName: "users"},
)
```

调用 `watchServiceKeyWith(ctx, instance, revision, factory, get)`；测试结束调用 `cancel()`，
不再创建或关闭 `registry.stopCh`。`TestHandleWatchEventsIgnoresInvalidMetadata` 传入
`instance`。

- [ ] **Step 5: 运行 watch、恢复和竞态测试**

Run:

```bash
gofmt -w naming/etcd/registry.go naming/etcd/registry_test.go naming/etcd/registration.go naming/etcd/registration_test.go
go test ./naming/etcd/... -count=1
go test -race ./naming/etcd/... -count=1
```

Expected: PASS。

- [ ] **Step 6: 提交服务级 watch 生命周期**

```bash
git add naming/etcd/registry.go naming/etcd/registry_test.go naming/etcd/registration.go naming/etcd/registration_test.go
git commit -m "fix: 绑定etcd watch与服务生命周期"
```

### Task 5: 完成 Unregister、Close 和单 client 生命周期

**Files:**
- Modify: `naming/etcd/registry.go:50-145,411-437`
- Modify: `naming/etcd/registration.go`
- Modify: `naming/etcd/registration_test.go`

- [ ] **Step 1: 写入注销后不恢复测试**

增加：

```go
func TestUnregisterStopsRecoveryAndRemovesService(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	meta := metadata.ServiceRegisterMetadata{ServiceName: "trace"}
	if err := registry.Register(meta.ServiceName, meta); err != nil {
		t.Fatal(err)
	}

	if err := registry.Unregister(meta.ServiceName); err != nil {
		t.Fatal(err)
	}
	client.expireLease(1)
	time.Sleep(2 * leaseRetryInitialDelay)

	if got := len(client.snapshotPuts()); got != 1 {
		t.Fatalf("puts after unregister = %d, want 1", got)
	}
	_, exists := registry.services.Load(meta.ServiceName)
	if exists {
		t.Fatal("service still present after unregister")
	}
}
```

- [ ] **Step 2: 写入并发安全且幂等关闭测试**

增加：

```go
func TestCloseStopsServicesAndClosesClientOnce(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	for _, name := range []string{"trace", "metrics"} {
		if err := registry.Register(name, metadata.ServiceRegisterMetadata{
			ServiceName: name,
		}); err != nil {
			t.Fatal(err)
		}
	}

	var wg sync.WaitGroup
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := registry.Close(); err != nil {
				t.Errorf("Close() error = %v", err)
			}
		}()
	}
	wg.Wait()

	client.mu.Lock()
	closes, revokes := client.closes, len(client.revokes)
	client.mu.Unlock()
	if closes != 1 {
		t.Fatalf("client closes = %d, want 1", closes)
	}
	if revokes != 2 {
		t.Fatalf("lease revokes = %d, want 2", revokes)
	}
	if err := registry.Register("late", metadata.ServiceRegisterMetadata{
		ServiceName: "late",
	}); !errors.Is(err, errRegistryClosed) {
		t.Fatalf("late Register error = %v, want %v", err, errRegistryClosed)
	}
}
```

同一步增加并发生命周期压力测试；`errRegistryClosed` 是关闭竞态下唯一允许的注册错误：

```go
func TestConcurrentRegisterUnregisterAndClose(t *testing.T) {
	client := newFakeRegistryClient()
	registry := newTestRegistry(client)
	var wg sync.WaitGroup

	for i := range 20 {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			name := fmt.Sprintf("service-%d", index%3)
			err := registry.Register(name, metadata.ServiceRegisterMetadata{
				ServiceName: name,
			})
			if err != nil && !errors.Is(err, errRegistryClosed) {
				t.Errorf("Register(%q) error = %v", name, err)
				return
			}
			if err == nil {
				_ = registry.Unregister(name)
			}
		}(i)
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		_ = registry.Close()
	}()
	wg.Wait()
}
```

- [ ] **Step 3: 运行测试，确认当前注销和关闭不满足生命周期要求**

Run:

```bash
go test ./naming/etcd/... -run 'TestUnregisterStopsRecovery|TestCloseStopsServices' -count=1
```

Expected: FAIL，注销后服务未从 map 删除，或并发 Close 发生重复 close/撤销。

- [ ] **Step 4: 实现停止、撤销和错误汇总**

在 `registration.go` 增加：

```go
func (registry *etcd) stopInstance(instance *serviceRegistryInstance) error {
	instance.cancel()
	leaseID := instance.currentLease()
	var revokeErr error
	if leaseID != 0 {
		ctx, cancel := context.WithTimeout(context.Background(), registry.dialTimeout)
		_, revokeErr = registry.client.Revoke(ctx, leaseID)
		cancel()
	}
	instance.wg.Wait()
	return revokeErr
}
```

重写 `Unregister`：

```go
func (registry *etcd) Unregister(serviceName string) error {
	registry.lifecycleMu.Lock()
	value, ok := registry.services.LoadAndDelete(serviceName)
	if !ok {
		registry.lifecycleMu.Unlock()
		return nil
	}
	instance := value.(*serviceRegistryInstance)
	err := registry.stopInstance(instance)
	registry.lifecycleMu.Unlock()
	log.Printf(
		"unregister gRPC service: service=%s instance=%s key=%s",
		serviceName,
		instance.instanceID,
		instance.serviceKey,
	)
	return err
}
```

重写 `Close`，使用标准库 `stderrors.Join`：

```go
func (registry *etcd) Close() error {
	registry.closeOnce.Do(func() {
		registry.lifecycleMu.Lock()
		registry.closed = true
		var instances []*serviceRegistryInstance
		registry.services.Range(func(name, value any) bool {
			instance := value.(*serviceRegistryInstance)
			instances = append(instances, instance)
			registry.services.Delete(name)
			return true
		})
		registry.lifecycleMu.Unlock()

		registry.cancel()
		var closeErrors []error
		for _, instance := range instances {
			if err := registry.stopInstance(instance); err != nil {
				closeErrors = append(closeErrors, err)
			}
		}
		if err := registry.client.Close(); err != nil {
			closeErrors = append(closeErrors, err)
		}
		registry.closeErr = stderrors.Join(closeErrors...)
	})
	return registry.closeErr
}
```

- [ ] **Step 5: 删除手动健康检查 client 替换**

从 `NewEtcdRegistry` 删除整个“每 5 秒 `Status`，失败后 new client 并重新 Register”的
goroutine。保留构造阶段的初始 `Status` 验证。删除不再使用的 `stopCh` 和相关初始化。
同步从 `newTestRegistry` 删除 `stopCh` 字段，并把
`TestRegisterSameServiceIsIdempotent` 结尾的手工
`client.closeKeepAlives()`/`close(registry.stopCh)`
替换为：

```go
if err := registry.Unregister(meta.ServiceName); err != nil {
	t.Fatal(err)
}
```

这一步完成后，运行时只有构造成功的单个 `registry.client`；连接恢复由 clientv3 完成，
租约失效恢复由 `maintainLease` 完成。

- [ ] **Step 6: 运行关闭、恢复和竞态测试**

Run:

```bash
gofmt -w naming/etcd/registry.go naming/etcd/registration.go naming/etcd/registration_test.go
go test ./naming/etcd/... -count=1
go test -race ./naming/etcd/... -count=1
```

Expected: PASS，且无 data race、panic 或 goroutine 超时。

- [ ] **Step 7: 提交资源回收和单 client 生命周期**

```bash
git add naming/etcd/registry.go naming/etcd/registration.go naming/etcd/registration_test.go
git commit -m "fix: 完善etcd注册资源回收"
```

### Task 6: 全量验证和文档一致性检查

**Files:**
- Modify only if verification exposes a defect:
  - `naming/etcd/registry.go`
  - `naming/etcd/registration.go`
  - `naming/etcd/registry_test.go`
  - `naming/etcd/registration_test.go`

- [ ] **Step 1: 检查不再存在运行时 client 替换和随机恢复身份**

Run:

```bash
rg -n 'health check|reconnect to etcd|clientv3.New|uuid.New' \
  naming/etcd/registry.go naming/etcd/registration.go
```

Expected:

- `clientv3.New` 只在构造函数出现；
- `uuid.New` 只在 `newServiceRegistryInstance` 出现；
- 不再包含运行时 `health check` 或 `reconnect to etcd` 逻辑。

- [ ] **Step 2: 运行格式、单元测试和竞态检查**

Run:

```bash
gofmt -w naming/etcd/*.go
go test ./naming/etcd/... -count=1
go test -race ./naming/etcd/... -count=1
```

Expected: PASS。

- [ ] **Step 3: 运行全仓库验证**

Run:

```bash
go test ./... -count=1
go test -race ./... -count=1
go vet ./...
go build ./...
```

Expected: 所有命令退出码为 0。

- [ ] **Step 4: 检查工作区和提交历史**

Run:

```bash
git status --short
git log --oneline -6
```

Expected: 工作区干净；历史包含本计划中的五个实现提交。

- [ ] **Step 5: 如验证阶段产生修正，单独提交**

仅当 Step 2 或 Step 3 暴露并修复了问题时执行：

```bash
git add naming/etcd/registry.go naming/etcd/registration.go naming/etcd/registry_test.go naming/etcd/registration_test.go
git commit -m "fix: 完善etcd注册生命周期边界"
```
