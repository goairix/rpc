package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// GetInstances 线性读取指定服务当前的全部实例快照。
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

	prefix := b.servicePrefix(serviceName)
	resp, err := b.client.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("etcd: get %s: %w", serviceName, err)
	}
	instances := make([]naming.Instance, 0, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var inst naming.Instance
		if err := json.Unmarshal(kv.Value, &inst); err != nil {
			continue
		}
		instances = append(instances, inst)
	}
	return instances, nil
}

// Watch 原子获取指定服务初始快照并从 revision+1 开始监听变更。
// 首次 Next(ctx) 立即返回初始快照，后续 Next(ctx) 返回增量变更合并后的全量快照。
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

	wctx, wcancel := context.WithCancel(b.ctx)
	w := &etcdWatcher{
		backend:   b,
		prefix:    b.servicePrefix(serviceName),
		ctx:       wctx,
		cancel:    wcancel,
		snapshots: make(chan []naming.Instance, 1),
		failed:    make(chan struct{}),
		done:      make(chan struct{}),
		instances: make(map[string]naming.Instance),
	}

	// 将调用方 ctx 与 backend 生命周期合并，防止 loadSnapshot 阻塞 Close。
	snapCtx, snapCancel := context.WithCancel(ctx)
	stopWatchParent := context.AfterFunc(b.ctx, snapCancel)
	initRev, err := w.loadSnapshot(snapCtx)
	stopWatchParent()
	snapCancel()
	if err != nil {
		wcancel()
		return nil, err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		wcancel()
		return nil, ErrBackendClosed
	}
	b.watchers[w] = struct{}{}
	b.mu.Unlock()

	w.pushSnapshot(w.snapshotSlice())

	go func() {
		defer close(w.done)
		w.watchLoop(initRev)
	}()

	return w, nil
}

type etcdWatcher struct {
	backend   *Backend
	prefix    string
	ctx       context.Context
	cancel    context.CancelFunc
	snapshots chan []naming.Instance
	failed    chan struct{}
	fatalOnce sync.Once
	fatalErr  error
	done      chan struct{}
	closeOnce sync.Once

	instances map[string]naming.Instance
}

func (w *etcdWatcher) loadSnapshot(ctx context.Context) (int64, error) {
	resp, err := w.backend.client.Get(ctx, w.prefix, clientv3.WithPrefix())
	if err != nil {
		return 0, fmt.Errorf("etcd: snapshot %s: %w", w.prefix, err)
	}
	next := make(map[string]naming.Instance, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var inst naming.Instance
		if err := json.Unmarshal(kv.Value, &inst); err != nil {
			continue
		}
		key := string(kv.Key)
		if key == "" {
			key = inst.ID
		}
		next[key] = inst
	}
	w.instances = next
	if resp.Header == nil {
		return 0, nil
	}
	return resp.Header.Revision, nil
}

func (w *etcdWatcher) snapshotSlice() []naming.Instance {
	out := make([]naming.Instance, 0, len(w.instances))
	for _, inst := range w.instances {
		out = append(out, inst.Clone())
	}
	return out
}

func (w *etcdWatcher) pushSnapshot(snap []naming.Instance) {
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

func (w *etcdWatcher) setError(err error) {
	w.fatalOnce.Do(func() {
		w.fatalErr = err
		close(w.failed)
	})
}

func (w *etcdWatcher) watchLoop(revision int64) {
	retryDelay := watchRetryInitialDelay
	needResync := false

	for {
		if w.ctx.Err() != nil {
			return
		}
		if needResync {
			opCtx, opCancel := context.WithTimeout(w.ctx, w.backend.dialTimeout)
			rev, err := w.loadSnapshot(opCtx)
			opCancel()
			if err != nil {
				if w.ctx.Err() != nil {
					return
				}
				if !isRetriableWatchError(err) {
					w.setError(err)
					return
				}
				if !waitTimer(w.ctx, retryDelay) {
					return
				}
				retryDelay = min(retryDelay*2, watchRetryMaxDelay)
				continue
			}
			revision = rev
			needResync = false
			retryDelay = watchRetryInitialDelay
			w.pushSnapshot(w.snapshotSlice())
		}

		rch := w.backend.client.Watch(
			w.ctx,
			w.prefix,
			clientv3.WithPrefix(),
			clientv3.WithRev(revision+1),
		)

		restart := false
		for !restart {
			select {
			case <-w.ctx.Done():
				return
			case resp, ok := <-rch:
				if !ok {
					needResync = true
					restart = true
					continue
				}
				if resp.Canceled {
					if w.ctx.Err() != nil {
						return
					}
					watchErr := resp.Err()
					if resp.CompactRevision == 0 && !isRetriableWatchError(watchErr) {
						w.setError(watchErr)
						return
					}
					needResync = true
					restart = true
					continue
				}

				retryDelay = watchRetryInitialDelay
				snapshotRev := revision
				changed := false
				for _, ev := range resp.Events {
					if ev == nil || ev.Kv == nil {
						continue
					}
					if ev.Kv.ModRevision != 0 && ev.Kv.ModRevision <= snapshotRev {
						continue
					}
					if w.applyEvent(ev) {
						changed = true
					}
					if ev.Kv.ModRevision > revision {
						revision = ev.Kv.ModRevision
					}
				}
				if changed {
					w.pushSnapshot(w.snapshotSlice())
				}
			}
		}

		if !waitTimer(w.ctx, retryDelay) {
			return
		}
		retryDelay = min(retryDelay*2, watchRetryMaxDelay)
	}
}

func (w *etcdWatcher) applyEvent(ev *clientv3.Event) bool {
	if ev == nil || ev.Kv == nil {
		return false
	}
	rawKey := string(ev.Kv.Key)
	switch ev.Type {
	case mvccpb.PUT:
		var inst naming.Instance
		if err := json.Unmarshal(ev.Kv.Value, &inst); err != nil {
			return false
		}
		key := rawKey
		if key == "" {
			key = inst.ID
		}
		w.instances[key] = inst
		return true
	case mvccpb.DELETE:
		if _, ok := w.instances[rawKey]; ok {
			delete(w.instances, rawKey)
			return true
		}
		return false
	}
	return false
}

func (w *etcdWatcher) Next(ctx context.Context) ([]naming.Instance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-w.failed:
		return nil, w.fatalErr
	case <-w.ctx.Done():
		return nil, ErrBackendClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	select {
	case snap := <-w.snapshots:
		return snap, nil
	case <-w.failed:
		return nil, w.fatalErr
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.ctx.Done():
		return nil, ErrBackendClosed
	}
}

func (w *etcdWatcher) Close() error {
	w.closeOnce.Do(func() {
		w.cancel()
		w.backend.mu.Lock()
		delete(w.backend.watchers, w)
		w.backend.mu.Unlock()
		<-w.done
	})
	return nil
}

func isRetriableWatchError(err error) bool {
	if err == nil || errors.Is(err, rpctypes.ErrCompacted) || errors.Is(err, rpctypes.ErrFutureRev) {
		return true
	}
	switch status.Code(err) {
	case codes.Canceled, codes.Unknown, codes.DeadlineExceeded,
		codes.ResourceExhausted, codes.Aborted, codes.Internal, codes.Unavailable:
		return true
	default:
		return false
	}
}

func waitTimer(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
