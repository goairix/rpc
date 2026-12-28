// Package static 提供零外部依赖的内存静态服务发现实现，适用于固定节点列表与单元测试。
package static

import (
	"context"
	"errors"
	"sync"

	"github.com/goairix/rpc/naming"
)

// Discovery 线程安全的内存静态服务发现后端。
type Discovery struct {
	mu       sync.RWMutex
	services map[string][]naming.Instance
	watchers map[string]map[*staticWatcher]struct{}
	closed   bool
}

var _ naming.Discovery = (*Discovery)(nil)

// New 使用初始服务实例映射创建静态服务发现实例。
func New(initial map[string][]naming.Instance) *Discovery {
	services := make(map[string][]naming.Instance, len(initial))
	for svc, insts := range initial {
		services[svc] = cloneInstances(insts)
	}
	return &Discovery{
		services: services,
		watchers: make(map[string]map[*staticWatcher]struct{}),
	}
}

// Set 更新指定服务的完整实例列表，并实时推送给所有活跃 Watcher。
func (d *Discovery) Set(serviceName string, instances []naming.Instance) {
	cloned := cloneInstances(instances)
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return
	}
	d.services[serviceName] = cloned
	for w := range d.watchers[serviceName] {
		w.push(cloneInstances(cloned))
	}
	d.mu.Unlock()
}

func (d *Discovery) GetInstances(_ context.Context, serviceName string) ([]naming.Instance, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		return nil, errors.New("static discovery is closed")
	}
	return cloneInstances(d.services[serviceName]), nil
}

func (d *Discovery) Watch(_ context.Context, serviceName string) (naming.Watcher, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil, errors.New("static discovery is closed")
	}
	w := &staticWatcher{
		parent:      d,
		serviceName: serviceName,
		ch:          make(chan []naming.Instance, 1),
		closed:      make(chan struct{}),
	}
	w.push(cloneInstances(d.services[serviceName]))
	if d.watchers[serviceName] == nil {
		d.watchers[serviceName] = make(map[*staticWatcher]struct{})
	}
	d.watchers[serviceName][w] = struct{}{}
	return w, nil
}

func (d *Discovery) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	var toClose []*staticWatcher
	for _, ws := range d.watchers {
		for w := range ws {
			toClose = append(toClose, w)
		}
	}
	d.watchers = nil
	d.mu.Unlock()
	for _, w := range toClose {
		w.closeOnly()
	}
	return nil
}

type staticWatcher struct {
	parent      *Discovery
	serviceName string
	ch          chan []naming.Instance
	closeOnce   sync.Once
	closed      chan struct{}
}

func (w *staticWatcher) push(insts []naming.Instance) {
	// 合并尚未消费的旧快照，只保留最新全量快照，避免慢消费者阻塞 Set。
	for {
		select {
		case w.ch <- insts:
			return
		default:
			select {
			case <-w.ch:
			default:
			}
		}
	}
}

func (w *staticWatcher) Next(ctx context.Context) ([]naming.Instance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-w.closed:
		return nil, errors.New("static watcher closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.closed:
		return nil, errors.New("static watcher closed")
	case insts := <-w.ch:
		return insts, nil
	}
}

func (w *staticWatcher) closeOnly() {
	w.closeOnce.Do(func() { close(w.closed) })
}

func (w *staticWatcher) Close() error {
	w.closeOnly()
	w.parent.mu.Lock()
	if ws := w.parent.watchers[w.serviceName]; ws != nil {
		delete(ws, w)
		if len(ws) == 0 {
			delete(w.parent.watchers, w.serviceName)
		}
	}
	w.parent.mu.Unlock()
	return nil
}

func cloneInstances(src []naming.Instance) []naming.Instance {
	out := make([]naming.Instance, len(src))
	for i, inst := range src {
		out[i] = inst.Clone()
	}
	return out
}
