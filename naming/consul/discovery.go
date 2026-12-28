package consul

import (
	"context"
	"fmt"
	"maps"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/hashicorp/consul/api"
)

const (
	watchRetryInitial = 100 * time.Millisecond
	watchRetryMax     = 5 * time.Second
)

// GetInstances 查询 Consul 健康服务实例列表。
func (b *Backend) GetInstances(ctx context.Context, serviceName string) ([]naming.Instance, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return nil, ErrBackendClosed
	}

	qCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		qCtx, cancel = context.WithTimeout(ctx, b.dialTimeout)
		defer cancel()
	}
	entries, _, err := b.client.Health().Service(serviceName, "", b.passingOnly, (&api.QueryOptions{}).WithContext(qCtx))
	if err != nil {
		return nil, fmt.Errorf("consul: query service %s: %w", serviceName, err)
	}
	return entriesToInstances(serviceName, entries), nil
}

// Watch 原子获取初始快照与 WaitIndex，并通过 Consul Blocking Query 持续推送变更快照。
func (b *Backend) Watch(ctx context.Context, serviceName string) (naming.Watcher, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrBackendClosed
	}
	b.mu.Unlock()

	// 合并调用方 ctx 与 backend 生命周期，防止初始查询阻塞 Close。
	snapCtx, snapCancel := context.WithCancel(ctx)
	stopParent := context.AfterFunc(b.ctx, snapCancel)
	entries, meta, err := b.client.Health().Service(serviceName, "", b.passingOnly, (&api.QueryOptions{}).WithContext(snapCtx))
	stopParent()
	snapCancel()
	if err != nil {
		return nil, fmt.Errorf("consul: initial watch %s: %w", serviceName, err)
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrBackendClosed
	}
	wctx, wcancel := context.WithCancel(b.ctx)
	w := &consulWatcher{
		backend:     b,
		serviceName: serviceName,
		ctx:         wctx,
		cancel:      wcancel,
		snapshots:   make(chan []naming.Instance, 1),
		done:        make(chan struct{}),
	}
	b.watchers[w] = struct{}{}
	b.mu.Unlock()

	var lastIndex uint64 = 1
	if meta != nil && meta.LastIndex > 0 {
		lastIndex = meta.LastIndex
	}
	w.pushSnapshot(entriesToInstances(serviceName, entries))

	go func() {
		defer close(w.done)
		w.watchLoop(lastIndex)
	}()
	return w, nil
}

type consulWatcher struct {
	backend     *Backend
	serviceName string
	ctx         context.Context
	cancel      context.CancelFunc
	snapshots   chan []naming.Instance
	done        chan struct{}
	closeOnce   sync.Once
}

func (w *consulWatcher) pushSnapshot(snap []naming.Instance) {
	for {
		select {
		case w.snapshots <- snap:
			return
		default:
			select {
			case <-w.snapshots:
			default:
			}
		}
	}
}

func (w *consulWatcher) watchLoop(lastIndex uint64) {
	retryDelay := watchRetryInitial
	queryTimeout := w.backend.waitTime + w.backend.dialTimeout + 10*time.Second
	for {
		if w.ctx.Err() != nil {
			return
		}
		qCtx, qCancel := context.WithTimeout(w.ctx, queryTimeout)
		q := (&api.QueryOptions{
			WaitIndex: lastIndex,
			WaitTime:  w.backend.waitTime,
		}).WithContext(qCtx)

		entries, meta, err := w.backend.client.Health().Service(w.serviceName, "", w.backend.passingOnly, q)
		qCancel()
		if err != nil {
			if w.ctx.Err() != nil {
				return
			}
			timer := time.NewTimer(retryDelay)
			select {
			case <-w.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			retryDelay = min(retryDelay*2, watchRetryMax)
			continue
		}

		if meta == nil || meta.LastIndex == 0 {
			// 异常返回缺失或为 0 的 X-Consul-Index 时退避重试，避免无退避 CPU/HTTP 空转。
			timer := time.NewTimer(retryDelay)
			select {
			case <-w.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}
			retryDelay = min(retryDelay*2, watchRetryMax)
			continue
		}

		retryDelay = watchRetryInitial
		nextIndex := meta.LastIndex
		if nextIndex != lastIndex {
			lastIndex = nextIndex
			w.pushSnapshot(entriesToInstances(w.serviceName, entries))
		}
	}
}

func (w *consulWatcher) Next(ctx context.Context) ([]naming.Instance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-w.ctx.Done():
		return nil, ErrBackendClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	select {
	case snap := <-w.snapshots:
		return snap, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.ctx.Done():
		return nil, ErrBackendClosed
	}
}

func (w *consulWatcher) Close() error {
	w.closeOnce.Do(func() {
		w.cancel()
		w.backend.mu.Lock()
		delete(w.backend.watchers, w)
		w.backend.mu.Unlock()
		<-w.done
	})
	return nil
}

func entriesToInstances(serviceName string, entries []*api.ServiceEntry) []naming.Instance {
	instances := make([]naming.Instance, 0, len(entries))
	for _, entry := range entries {
		if entry == nil || entry.Service == nil {
			continue
		}
		svc := entry.Service
		host := svc.Address
		if host == "" && entry.Node != nil {
			host = entry.Node.Address
		}
		if host == "" || svc.Port <= 0 {
			continue
		}

		meta := maps.Clone(svc.Meta)
		weight := svc.Weights.Passing
		if rawWeight, ok := meta[metaKeyWeight]; ok {
			if parsed, err := strconv.Atoi(rawWeight); err == nil && parsed > 0 {
				weight = parsed
			}
			delete(meta, metaKeyWeight)
		}
		if weight <= 0 {
			weight = naming.DefaultWeight
		}

		var registerTime int64
		if rawTS, ok := meta[metaKeyRegisterTime]; ok {
			if parsed, err := strconv.ParseInt(rawTS, 10, 64); err == nil {
				registerTime = parsed
			}
			delete(meta, metaKeyRegisterTime)
		}
		version := meta[metaKeyVersion]
		delete(meta, metaKeyVersion)
		env := meta[metaKeyEnv]
		delete(meta, metaKeyEnv)

		status := naming.StatusUp
		if entry.Checks.AggregatedStatus() == api.HealthCritical {
			status = naming.StatusDown
		}

		instances = append(instances, naming.Instance{
			ID:           svc.ID,
			ServiceName:  serviceName,
			Address:      net.JoinHostPort(host, strconv.Itoa(svc.Port)),
			Version:      version,
			Env:          env,
			Weight:       weight,
			Status:       status,
			Tags:         append([]string(nil), svc.Tags...),
			Metadata:     meta,
			RegisterTime: registerTime,
		})
	}
	return instances
}
