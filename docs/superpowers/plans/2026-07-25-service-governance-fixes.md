# Service Governance Dynamic Refresh Fixes Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make live weight changes reach the weighted picker without reconnecting SubConns, align the default weight with 100, and make registry self-watch recoverable and safely cancellable.

**Architecture:** Replace the gRPC `base` picker builder with a small custom balancer that owns logical-address entries and always stores each entry's latest resolver address. Keep weight in `BalancerAttributes`, so weight-only updates refresh the picker but do not change connection identity. Run registry watch through a restartable loop beginning at the registration Put revision, reconcile the current value after compaction, and copy callbacks before invoking them.

**Tech Stack:** Go 1.23, gRPC-Go v1.71.1 balancer API, etcd client v3.5.21 watch API, Go `testing`

---

## Review Amendments

These corrections supersede the initial Task 2 and Task 3 snippets below:

- Preserve gRPC base-balancer failure semantics: once a SubConn reaches
  `TransientFailure`, ignore its Idle/Connecting aggregation transitions while reconnecting and
  keep the original connection-error picker until the SubConn becomes Ready.
- On compaction, perform a linearizable Get of the watched key, dispatch that current value, and
  restart at `GetResponse.Header.Revision + 1`. Restarting directly at
  `CompactRevision + 1` can permanently miss the current governance state.
- Treat non-compaction canceled watch responses as terminal, because etcd reports them for
  non-recoverable failures. Retry unexpected channel closures with cancellable exponential backoff
  capped at five seconds.
- The regression tests are
  `TestBalancerKeepsTransientFailureUntilReady`,
  `TestWatchServiceKeyResyncsCurrentValueAfterCompaction`,
  `TestWatchServiceKeyStopsAfterPermanentCancellation`, and
  `TestNextWatchRetryDelay`.

## File Structure

| Operation | File | Responsibility |
|---|---|---|
| Modify | `naming/etcd/resolver.go` | Default weight and testable resolver watch-event application |
| Create | `naming/etcd/resolver_test.go` | Weight fallback and status transition tests |
| Modify | `balancer/balancer.go` | Custom SubConn-owning weighted balancer and SWRR picker |
| Create | `balancer/balancer_test.go` | Picker distribution and live weight refresh tests |
| Modify | `naming/etcd/registry.go` | Revision-safe restartable watch and lock-free callback invocation |
| Create | `naming/etcd/registry_test.go` | Watch recovery, event dispatch, and callback reentrancy tests |

### Task 1: Resolver weight fallback and state transition coverage

**Files:**
- Modify: `naming/etcd/resolver.go`
- Create: `naming/etcd/resolver_test.go`

- [ ] **Step 1: Write the failing default-weight test**

Create table-driven tests that build addresses with missing, malformed, zero, negative, and valid
`WeightAddrInfo` values:

```go
func TestGetWeightFromAddr(t *testing.T) {
	tests := []struct {
		name string
		addr grpcResolver.Address
		want int
	}{
		{name: "missing attributes", addr: grpcResolver.Address{}, want: 100},
		{
			name: "wrong attribute type",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(weightAttributeKey{}, "invalid"),
			},
			want: 100,
		},
		{
			name: "zero weight",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(weightAttributeKey{}, WeightAddrInfo{}),
			},
			want: 100,
		},
		{
			name: "negative weight",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(
					weightAttributeKey{},
					WeightAddrInfo{Weight: -1},
				),
			},
			want: 100,
		},
		{
			name: "valid weight",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(
					weightAttributeKey{},
					WeightAddrInfo{Weight: 50},
				),
			},
			want: 50,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GetWeightFromAddr(tt.addr); got != tt.want {
				t.Fatalf("GetWeightFromAddr() = %d, want %d", got, tt.want)
			}
		})
	}
}
```

- [ ] **Step 2: Run the test and verify RED**

Run:

```bash
go test ./naming/etcd -run '^TestGetWeightFromAddr$'
```

Expected: FAIL because missing and invalid weights currently return 1 instead of 100.

- [ ] **Step 3: Implement the default**

Add a single constant and use it for all fallback branches:

```go
const defaultWeight = 100

func GetWeightFromAddr(addr grpcResolver.Address) int {
	if addr.BalancerAttributes == nil {
		return defaultWeight
	}
	wi, ok := addr.BalancerAttributes.Value(weightAttributeKey{}).(WeightAddrInfo)
	if !ok || wi.Weight <= 0 {
		return defaultWeight
	}
	return wi.Weight
}
```

- [ ] **Step 4: Run the test and verify GREEN**

Run:

```bash
go test ./naming/etcd -run '^TestGetWeightFromAddr$'
```

Expected: PASS.

- [ ] **Step 5: Write the failing resolver status-transition test**

Add a fake resolver ClientConn by embedding `grpcResolver.ClientConn` and capturing the latest state:

```go
type recordingResolverClientConn struct {
	grpcResolver.ClientConn
	state grpcResolver.State
}

func (c *recordingResolverClientConn) UpdateState(state grpcResolver.State) error {
	c.state = state
	return nil
}

func TestHandleWatchEventFiltersStatusAndRestoresUpService(t *testing.T) {
	cc := &recordingResolverClientConn{}
	r := &resolver{cc: cc}
	meta := metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "127.0.0.1:9000",
		InstanceID:  "instance-1",
		Weight:      30,
		Status:      metadata.ServiceStatusDown,
	}

	r.handleWatchEvent(putEvent(t, meta))
	if _, ok := r.store.Load(meta.Address); ok {
		t.Fatal("down service remained in resolver store")
	}

	meta.Status = metadata.ServiceStatusUp
	r.handleWatchEvent(putEvent(t, meta))
	if _, ok := r.store.Load(meta.Address); !ok {
		t.Fatal("up service was not restored to resolver store")
	}
	if got := GetWeightFromAddr(cc.state.Addresses[0]); got != 30 {
		t.Fatalf("resolved weight = %d, want 30", got)
	}
}

func putEvent(t *testing.T, meta metadata.ServiceMetadata) *clientv3.Event {
	t.Helper()
	value, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return &clientv3.Event{
		Type: mvccpb.PUT,
		Kv:   &mvccpb.KeyValue{Value: value},
	}
}
```

- [ ] **Step 6: Run the status test and verify RED**

Run:

```bash
go test ./naming/etcd -run '^TestHandleWatchEventFiltersStatusAndRestoresUpService$'
```

Expected: build FAIL because `handleWatchEvent` does not exist.

- [ ] **Step 7: Extract event application without changing behavior**

Change the watch loop to call:

```go
for _, event := range keyWatchCh.Events {
	r.handleWatchEvent(event)
}
```

Move the existing PUT and DELETE switch into:

```go
func (r *resolver) handleWatchEvent(event *clientv3.Event) {
	switch event.Type {
	case mvccpb.PUT:
		var serviceMetadata metadata.ServiceMetadata
		if err := serviceMetadata.Unmarshal(event.Kv.Value); err != nil {
			return
		}
		if serviceMetadata.Status == metadata.ServiceStatusUp {
			r.store.Store(serviceMetadata.Address, serviceMetadata)
		} else {
			r.store.Delete(serviceMetadata.Address)
		}
		r.updateTargetState()
	case mvccpb.DELETE:
		r.store.Range(func(key, value any) bool {
			meta, ok := value.(metadata.ServiceMetadata)
			if ok && strings.HasSuffix(string(event.Kv.Key), meta.InstanceID) {
				r.store.Delete(key)
				return false
			}
			return true
		})
		r.updateTargetState()
	}
}
```

Retain the existing log messages in their corresponding branches.

- [ ] **Step 8: Run resolver tests**

Run:

```bash
go test ./naming/etcd
```

Expected: PASS.

- [ ] **Step 9: Commit resolver changes**

```bash
git add naming/etcd/resolver.go naming/etcd/resolver_test.go
git commit -m "test: 覆盖resolver状态与默认权重"
```

### Task 2: Replace the base balancer with a live-weight-aware balancer

**Files:**
- Modify: `balancer/balancer.go`
- Create: `balancer/balancer_test.go`

- [ ] **Step 1: Write the failing picker distribution test**

Create three embedded fake SubConns and verify one full 5:3:2 cycle:

```go
type fakeSubConn struct {
	balancer.SubConn
	connects int
	shutdowns int
}

func (s *fakeSubConn) Connect()  { s.connects++ }
func (s *fakeSubConn) Shutdown() { s.shutdowns++ }

func TestWeightedPickerDistributesOneFullCycle(t *testing.T) {
	a, b, c := &fakeSubConn{}, &fakeSubConn{}, &fakeSubConn{}
	picker := &weightedPicker{items: []*weightedItem{
		{sc: a, weight: 5, effectiveWeight: 5},
		{sc: b, weight: 3, effectiveWeight: 3},
		{sc: c, weight: 2, effectiveWeight: 2},
	}}

	counts := map[balancer.SubConn]int{}
	for range 10 {
		result, err := picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		counts[result.SubConn]++
	}
	if counts[a] != 5 || counts[b] != 3 || counts[c] != 2 {
		t.Fatalf("pick counts = A:%d B:%d C:%d", counts[a], counts[b], counts[c])
	}
}
```

- [ ] **Step 2: Run the picker test**

Run:

```bash
go test ./balancer -run '^TestWeightedPickerDistributesOneFullCycle$'
```

Expected: PASS, recording the existing SWRR behavior before the structural change.

- [ ] **Step 3: Write the failing live weight refresh test**

Use a ClientConn fake that captures SubConn creation options and published picker states:

```go
type fakeClientConn struct {
	balancer.ClientConn
	subConns []*fakeSubConn
	options  []balancer.NewSubConnOptions
	state    balancer.State
}

func (c *fakeClientConn) NewSubConn(
	_ []grpcResolver.Address,
	opts balancer.NewSubConnOptions,
) (balancer.SubConn, error) {
	sc := &fakeSubConn{}
	c.subConns = append(c.subConns, sc)
	c.options = append(c.options, opts)
	return sc, nil
}

func (c *fakeClientConn) UpdateState(state balancer.State) {
	c.state = state
}

func TestBalancerRefreshesWeightWithoutRecreatingSubConn(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	initial := []grpcResolver.Address{
		weightedAddress("a", 100),
		weightedAddress("b", 100),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Addresses: initial},
	}); err != nil {
		t.Fatal(err)
	}
	cc.options[0].StateListener(balancer.SubConnState{ConnectivityState: connectivity.Ready})
	cc.options[1].StateListener(balancer.SubConnState{ConnectivityState: connectivity.Ready})

	updated := []grpcResolver.Address{
		weightedAddress("a", 10),
		weightedAddress("b", 90),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Addresses: updated},
	}); err != nil {
		t.Fatal(err)
	}
	if len(cc.subConns) != 2 {
		t.Fatalf("created %d SubConns, want 2", len(cc.subConns))
	}

	counts := map[balancer.SubConn]int{}
	for range 100 {
		result, err := cc.state.Picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		counts[result.SubConn]++
	}
	if counts[cc.subConns[0]] != 10 || counts[cc.subConns[1]] != 90 {
		t.Fatalf("updated pick counts = %v", counts)
	}
}
```

`weightedAddress` must construct the same etcd resolver attribute used in production. Since the key
is private, add an exported constructor in `naming/etcd/resolver.go`:

```go
func WithWeight(addr grpcResolver.Address, weight int) grpcResolver.Address {
	addr.BalancerAttributes = attributes.New(
		weightAttributeKey{},
		WeightAddrInfo{Weight: weight},
	)
	return addr
}
```

Use it both in `updateTargetState` and the test:

```go
func weightedAddress(address string, weight int) grpcResolver.Address {
	return etcd.WithWeight(grpcResolver.Address{Addr: address}, weight)
}
```

- [ ] **Step 4: Run the live refresh test and verify RED**

Run:

```bash
go test ./balancer -run '^TestBalancerRefreshesWeightWithoutRecreatingSubConn$'
```

Expected: build FAIL because `newBuilder` does not yet exist; the current registered builder is the
gRPC base builder and cannot expose refreshed address state.

- [ ] **Step 5: Implement the custom builder and logical address entries**

Replace `base.NewBalancerBuilder` registration with:

```go
func init() {
	balancer.Register(newBuilder())
}

func newBuilder() balancer.Builder {
	return &weightedBuilder{}
}

type weightedBuilder struct{}

func (*weightedBuilder) Name() string { return Name }

func (*weightedBuilder) Build(
	cc balancer.ClientConn,
	_ balancer.BuildOptions,
) balancer.Balancer {
	return &weightedBalancer{
		cc:        cc,
		subConns:  grpcResolver.NewAddressMap(),
		bySubConn: make(map[balancer.SubConn]*weightedSubConn),
	}
}

type weightedSubConn struct {
	addr  grpcResolver.Address
	sc    balancer.SubConn
	state connectivity.State
	err   error
}

type weightedBalancer struct {
	cc          balancer.ClientConn
	subConns    *grpcResolver.AddressMap
	bySubConn   map[balancer.SubConn]*weightedSubConn
	resolverErr error
}
```

Implement resolver updates so existing entries receive the latest address:

```go
func (b *weightedBalancer) UpdateClientConnState(state balancer.ClientConnState) error {
	seen := grpcResolver.NewAddressMap()
	for _, addr := range state.ResolverState.Addresses {
		seen.Set(addr, nil)
		if value, ok := b.subConns.Get(addr); ok {
			value.(*weightedSubConn).addr = addr
			continue
		}

		entry := &weightedSubConn{addr: addr, state: connectivity.Idle}
		var sc balancer.SubConn
		newSC, err := b.cc.NewSubConn(
			[]grpcResolver.Address{addr},
			balancer.NewSubConnOptions{
				HealthCheckEnabled: true,
				StateListener: func(state balancer.SubConnState) {
					b.updateSubConnState(sc, state)
				},
			},
		)
		if err != nil {
			continue
		}
		sc = newSC
		entry.sc = sc
		b.subConns.Set(addr, entry)
		b.bySubConn[sc] = entry
		sc.Connect()
	}

	for _, addr := range b.subConns.Keys() {
		if _, ok := seen.Get(addr); ok {
			continue
		}
		entry, _ := b.subConns.Get(addr)
		item := entry.(*weightedSubConn)
		delete(b.bySubConn, item.sc)
		b.subConns.Delete(addr)
		item.sc.Shutdown()
	}

	b.resolverErr = nil
	b.publishState()
	if len(state.ResolverState.Addresses) == 0 {
		return balancer.ErrBadResolverState
	}
	return nil
}
```

Add state updates, picker publication, resolver error handling, shutdown, and idle exit:

```go
func (b *weightedBalancer) updateSubConnState(
	sc balancer.SubConn,
	state balancer.SubConnState,
) {
	entry, ok := b.bySubConn[sc]
	if !ok {
		return
	}
	entry.state = state.ConnectivityState
	entry.err = state.ConnectionError
	if state.ConnectivityState == connectivity.Idle {
		sc.Connect()
	}
	b.publishState()
}

func (b *weightedBalancer) publishState() {
	items := make([]*weightedItem, 0, b.subConns.Len())
	hasConnecting := false
	var lastErr error
	for _, value := range b.subConns.Values() {
		entry := value.(*weightedSubConn)
		switch entry.state {
		case connectivity.Ready:
			weight := etcd.GetWeightFromAddr(entry.addr)
			items = append(items, &weightedItem{
				sc: entry.sc, weight: weight, effectiveWeight: weight,
			})
		case connectivity.Idle, connectivity.Connecting:
			hasConnecting = true
		case connectivity.TransientFailure:
			if entry.err != nil {
				lastErr = entry.err
			}
		}
	}
	if len(items) > 0 {
		b.cc.UpdateState(balancer.State{
			ConnectivityState: connectivity.Ready,
			Picker: &weightedPicker{items: items},
		})
		return
	}
	if hasConnecting {
		b.cc.UpdateState(balancer.State{
			ConnectivityState: connectivity.Connecting,
			Picker: base.NewErrPicker(balancer.ErrNoSubConnAvailable),
		})
		return
	}
	if lastErr == nil {
		lastErr = b.resolverErr
	}
	if lastErr == nil {
		lastErr = balancer.ErrNoSubConnAvailable
	}
	b.cc.UpdateState(balancer.State{
		ConnectivityState: connectivity.TransientFailure,
		Picker: base.NewErrPicker(lastErr),
	})
}

func (b *weightedBalancer) ResolverError(err error) {
	b.resolverErr = err
	b.publishState()
}

func (b *weightedBalancer) UpdateSubConnState(
	sc balancer.SubConn,
	state balancer.SubConnState,
) {
	b.updateSubConnState(sc, state)
}

func (b *weightedBalancer) Close() {
	for _, value := range b.subConns.Values() {
		value.(*weightedSubConn).sc.Shutdown()
	}
	b.subConns = grpcResolver.NewAddressMap()
	b.bySubConn = make(map[balancer.SubConn]*weightedSubConn)
}

func (b *weightedBalancer) ExitIdle() {
	for _, value := range b.subConns.Values() {
		entry := value.(*weightedSubConn)
		if entry.state == connectivity.Idle {
			entry.sc.Connect()
		}
	}
}
```

Keep `base.NewErrPicker` only for error pickers, or replace it with a local equivalent if the base
import would otherwise be misleading.

- [ ] **Step 6: Run balancer tests and verify GREEN**

Run:

```bash
go test ./balancer
```

Expected: PASS.

- [ ] **Step 7: Run resolver and balancer race tests**

Run:

```bash
go test -race ./balancer ./naming/etcd
```

Expected: PASS.

- [ ] **Step 8: Commit the balancer**

```bash
git add balancer/balancer.go balancer/balancer_test.go naming/etcd/resolver.go
git commit -m "fix: 动态刷新加权轮询权重"
```

### Task 3: Make registry callbacks reentrant and self-watch recoverable

**Files:**
- Modify: `naming/etcd/registry.go`
- Create: `naming/etcd/registry_test.go`

- [ ] **Step 1: Write the failing callback reentrancy test**

Invoke `notifyStatusChange` in a goroutine and have its callback register another callback:

```go
func TestNotifyStatusChangeAllowsCallbackRegistration(t *testing.T) {
	registry := &etcd{}
	done := make(chan struct{})
	registry.OnStatusChange(func(metadata.ServiceMetadata) {
		registry.OnStatusChange(func(metadata.ServiceMetadata) {})
		close(done)
	})

	go registry.notifyStatusChange(metadata.ServiceMetadata{})
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("callback deadlocked while registering another callback")
	}
}
```

- [ ] **Step 2: Run the callback test and verify RED**

Run:

```bash
go test ./naming/etcd -run '^TestNotifyStatusChangeAllowsCallbackRegistration$'
```

Expected: FAIL after one second because the current implementation invokes callbacks while holding
`callbackMu.RLock`.

- [ ] **Step 3: Copy callbacks under lock and invoke outside it**

```go
func (registry *etcd) notifyStatusChange(newMeta metadata.ServiceMetadata) {
	registry.callbackMu.RLock()
	callbacks := append(
		[]naming.StatusChangeCallback(nil),
		registry.statusChangeCallbacks...,
	)
	registry.callbackMu.RUnlock()

	for _, callback := range callbacks {
		if callback != nil {
			callback(newMeta)
		}
	}
}
```

- [ ] **Step 4: Run the callback test and verify GREEN**

Run:

```bash
go test ./naming/etcd -run '^TestNotifyStatusChangeAllowsCallbackRegistration$'
```

Expected: PASS.

- [ ] **Step 5: Write the failing watch recovery test**

Define a fake watch factory that first returns a compacted response and then a valid PUT:

```go
func TestWatchServiceKeyRestartsAfterCompaction(t *testing.T) {
	registry := &etcd{stopCh: make(chan struct{})}
	callback := make(chan metadata.ServiceMetadata, 1)
	registry.OnStatusChange(func(meta metadata.ServiceMetadata) {
		callback <- meta
	})

	first := make(chan clientv3.WatchResponse, 1)
	first <- clientv3.WatchResponse{Canceled: true, CompactRevision: 10}
	close(first)
	second := make(chan clientv3.WatchResponse, 1)
	second <- watchResponse(t, 12, metadata.ServiceMetadata{
		ServiceName: "users",
		Status:      metadata.ServiceStatusUp,
		Weight:      40,
	})

	var calls atomic.Int32
	revisions := make(chan int64, 2)
	factory := func(
		ctx context.Context,
		key string,
		opts ...clientv3.OpOption,
	) clientv3.WatchChan {
		revisions <- clientv3.OpGet(key, opts...).Rev()
		if calls.Add(1) == 1 {
			return first
		}
		return second
	}

	done := make(chan struct{})
	go func() {
		registry.watchServiceKeyWith("/grpc/users/instance-1", 8, factory)
		close(done)
	}()

	select {
	case meta := <-callback:
		if meta.Weight != 40 {
			t.Fatalf("callback weight = %d, want 40", meta.Weight)
		}
	case <-time.After(time.Second):
		t.Fatal("watch did not recover and deliver PUT")
	}
	close(registry.stopCh)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("watch did not stop after registry shutdown")
	}

	if firstRev, secondRev := <-revisions, <-revisions; firstRev != 8 || secondRev != 11 {
		t.Fatalf("watch revisions = %d, %d; want 8, 11", firstRev, secondRev)
	}
}
```

Create `watchResponse` with a real etcd PUT event:

```go
func watchResponse(
	t *testing.T,
	revision int64,
	meta metadata.ServiceMetadata,
) clientv3.WatchResponse {
	t.Helper()
	value, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return clientv3.WatchResponse{
		Header: etcdserverpb.ResponseHeader{Revision: revision},
		Events: []*clientv3.Event{{
			Type: mvccpb.PUT,
			Kv: &mvccpb.KeyValue{
				Value:       value,
				ModRevision: revision,
			},
		}},
	}
}
```

- [ ] **Step 6: Run the recovery test and verify RED**

Run:

```bash
go test ./naming/etcd -run '^TestWatchServiceKeyRestartsAfterCompaction$'
```

Expected: build FAIL because `watchServiceKeyWith` and `watchFactory` do not exist.

- [ ] **Step 7: Start watch at the registration revision**

Capture the Put response:

```go
putResp, err := registry.kv.Put(
	ctx,
	serviceKey,
	string(metadataBytes),
	clientv3.WithLease(resp.ID),
)
```

Start watching from the next revision:

```go
go registry.watchServiceKey(serviceKey, putResp.Header.Revision+1)
```

- [ ] **Step 8: Implement the restartable watch loop**

Add:

```go
const watchRetryDelay = 100 * time.Millisecond

type watchFactory func(
	context.Context,
	string,
	...clientv3.OpOption,
) clientv3.WatchChan

func (registry *etcd) watchServiceKey(serviceKey string, revision int64) {
	registry.watchServiceKeyWith(
		serviceKey,
		revision,
		func(
			ctx context.Context,
			key string,
			opts ...clientv3.OpOption,
		) clientv3.WatchChan {
			return registry.kv.Watch(ctx, key, opts...)
		},
	)
}

func (registry *etcd) watchServiceKeyWith(
	serviceKey string,
	nextRevision int64,
	watch watchFactory,
) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	for {
		watchCh := watch(ctx, serviceKey, clientv3.WithRev(nextRevision))
		restart := false
		for !restart {
			select {
			case <-registry.stopCh:
				return
			case response, ok := <-watchCh:
				if !ok {
					restart = true
					continue
				}
				if response.CompactRevision > 0 {
					nextRevision = response.CompactRevision + 1
					restart = true
					continue
				}
				if response.Canceled {
					log.Printf("watch service key canceled: %v", response.Err())
					restart = true
					continue
				}
				registry.handleWatchEvents(response.Events)
				if response.Header.Revision >= nextRevision {
					nextRevision = response.Header.Revision + 1
				}
			}
		}

		timer := time.NewTimer(watchRetryDelay)
		select {
		case <-registry.stopCh:
			if !timer.Stop() {
				<-timer.C
			}
			return
		case <-timer.C:
		}
	}
}

func (registry *etcd) handleWatchEvents(events []*clientv3.Event) {
	for _, event := range events {
		if event.Type != mvccpb.PUT {
			continue
		}
		var newMeta metadata.ServiceMetadata
		if err := newMeta.Unmarshal(event.Kv.Value); err != nil {
			log.Printf("watch self key unmarshal error: %v", err)
			continue
		}
		registry.notifyStatusChange(newMeta)
	}
}
```

- [ ] **Step 9: Run registry tests and verify GREEN**

Run:

```bash
go test ./naming/etcd
go test -race ./naming/etcd
```

Expected: both PASS.

- [ ] **Step 10: Commit registry changes**

```bash
git add naming/etcd/registry.go naming/etcd/registry_test.go
git commit -m "fix: 增强服务状态watch生命周期"
```

### Task 4: Full verification

**Files:**
- Verify all modified Go files

- [ ] **Step 1: Format all changed Go files**

Run:

```bash
gofmt -w balancer/balancer.go balancer/balancer_test.go \
  naming/etcd/resolver.go naming/etcd/resolver_test.go \
  naming/etcd/registry.go naming/etcd/registry_test.go
```

- [ ] **Step 2: Run focused tests**

Run:

```bash
go test ./balancer ./naming/etcd
```

Expected: PASS.

- [ ] **Step 3: Run complete tests with race detection**

Run:

```bash
go test -race ./...
```

Expected: all packages PASS.

- [ ] **Step 4: Run static and build verification**

Run:

```bash
go vet ./...
go build ./...
```

Expected: both exit 0 with no diagnostics.

- [ ] **Step 5: Verify only intended files changed**

Run:

```bash
git status --short
git diff --check
git diff --stat HEAD~3..HEAD
```

Expected: implementation and test files match this plan; the pre-existing untracked
`docs/superpowers/plans/2026-03-16-service-governance.md` remains untouched.
