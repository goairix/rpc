// Package registry 提供将 github.com/goairix/registry 适配为 github.com/goairix/rpc/naming 接口的薄适配器子模块。
package registry

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"sync"
	"time"

	base "github.com/goairix/registry"
	"github.com/goairix/rpc/naming"
)

// NewRegistrar 将 goairix/registry.Registrar 适配为 rpc/naming.Registrar。
func NewRegistrar(r base.Registrar, namespace string) naming.Registrar {
	return &registrarAdapter{inner: r, namespace: namespace}
}

// NewDiscovery 将 goairix/registry.Discovery 适配为 rpc/naming.Discovery。
func NewDiscovery(d base.Discovery, namespace string) naming.Discovery {
	return &discoveryAdapter{inner: d, namespace: namespace}
}

type registrarAdapter struct {
	inner     base.Registrar
	namespace string
}

func (a *registrarAdapter) Register(ctx context.Context, inst naming.Instance, opts ...naming.RegisterOption) (naming.Registration, error) {
	if a.inner == nil {
		return nil, errors.New("naming/registry: nil registrar")
	}
	if err := naming.ValidateServiceName(inst.ServiceName); err != nil {
		return nil, err
	}
	if inst.Address == "" {
		return nil, errors.New("naming/registry: instance address must not be empty")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var ropts naming.RegisterOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ropts)
		}
	}

	normalized := inst.Clone()
	if normalized.ID == "" {
		normalized.ID = generateInstanceID()
	}
	if normalized.RegisterTime == 0 {
		normalized.RegisterTime = time.Now().Unix()
	}

	baseInst := toRegistryInstance(normalized, a.namespace)
	adapter := &registrationAdapter{
		namespace: a.namespace,
		inst:      fromRegistryInstance(baseInst),
	}
	var baseOpts []base.RegisterOption
	if ropts.OnChange != nil {
		cb := ropts.OnChange
		baseOpts = append(baseOpts, base.WithOnChange(func(updated base.Instance) {
			converted := fromRegistryInstance(updated)
			adapter.mu.Lock()
			adapter.inst = converted.Clone()
			adapter.mu.Unlock()
			cb(converted)
		}))
	}
	reg, err := a.inner.Register(ctx, baseInst, baseOpts...)
	if err != nil {
		return nil, err
	}
	adapter.mu.Lock()
	adapter.inner = reg
	adapter.mu.Unlock()
	return adapter, nil
}

func (a *registrarAdapter) Close() error {
	if c, ok := a.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

type registrationAdapter struct {
	inner     base.Registration
	namespace string
	mu        sync.RWMutex
	inst      naming.Instance
}

func (r *registrationAdapter) Instance() naming.Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.inst.Clone()
}

func (r *registrationAdapter) Update(ctx context.Context, inst naming.Instance) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.RLock()
	next := inst.Clone()
	next.ID = r.inst.ID
	next.ServiceName = r.inst.ServiceName
	next.Address = r.inst.Address
	next.RegisterTime = r.inst.RegisterTime
	inner := r.inner
	r.mu.RUnlock()

	if err := inner.Update(ctx, toRegistryInstance(next, r.namespace)); err != nil {
		return err
	}
	r.mu.Lock()
	r.inst = next
	r.mu.Unlock()
	return nil
}

func (r *registrationAdapter) Deregister(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	r.mu.RLock()
	inner := r.inner
	r.mu.RUnlock()
	return inner.Revoke(ctx)
}

type discoveryAdapter struct {
	inner     base.Discovery
	namespace string
	mu        sync.Mutex
	closed    bool
	watchers  map[*watcherAdapter]struct{}
	closeOnce sync.Once
	closeErr  error
}

func (d *discoveryAdapter) GetInstances(ctx context.Context, serviceName string) ([]naming.Instance, error) {
	if d.inner == nil {
		return nil, errors.New("naming/registry: nil discovery")
	}
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	closed := d.closed
	d.mu.Unlock()
	if closed {
		return nil, errors.New("naming/registry: discovery closed")
	}

	sub, err := d.inner.Subscribe(ctx, base.Scope{
		Namespace: d.namespace,
		Protocol:  base.GRPC,
		Name:      serviceName,
	})
	if err != nil {
		return nil, err
	}
	defer sub.Close()
	snap := sub.Initial()
	if snap.Err != nil && snap.Instances == nil {
		return nil, snap.Err
	}
	return convertInstances(snap.Instances), nil
}

func (d *discoveryAdapter) Watch(ctx context.Context, serviceName string) (naming.Watcher, error) {
	if d.inner == nil {
		return nil, errors.New("naming/registry: nil discovery")
	}
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, errors.New("naming/registry: discovery closed")
	}
	d.mu.Unlock()

	sub, err := d.inner.Subscribe(ctx, base.Scope{
		Namespace: d.namespace,
		Protocol:  base.GRPC,
		Name:      serviceName,
	})
	if err != nil {
		return nil, err
	}
	initial := sub.Initial()
	w := &watcherAdapter{
		parent:         d,
		sub:            sub,
		initialPending: true,
		initial:        initial,
		closed:         make(chan struct{}),
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		sub.Close()
		return nil, errors.New("naming/registry: discovery closed")
	}
	if d.watchers == nil {
		d.watchers = make(map[*watcherAdapter]struct{})
	}
	d.watchers[w] = struct{}{}
	d.mu.Unlock()
	return w, nil
}

func (d *discoveryAdapter) Close() error {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		ws := make([]*watcherAdapter, 0, len(d.watchers))
		for w := range d.watchers {
			ws = append(ws, w)
			delete(d.watchers, w)
		}
		d.mu.Unlock()

		var errs []error
		for _, w := range ws {
			if err := w.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if c, ok := d.inner.(io.Closer); ok {
			if err := c.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		d.closeErr = errors.Join(errs...)
	})
	return d.closeErr
}

type watcherAdapter struct {
	parent         *discoveryAdapter
	sub            base.Subscription
	mu             sync.Mutex
	initialPending bool
	initial        base.Snapshot
	closed         chan struct{}
	closeOnce      sync.Once
}

func (w *watcherAdapter) Next(ctx context.Context) ([]naming.Instance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-w.closed:
		return nil, errors.New("naming/registry: watcher closed")
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}

	w.mu.Lock()
	if w.initialPending {
		select {
		case <-w.closed:
			w.mu.Unlock()
			return nil, errors.New("naming/registry: watcher closed")
		default:
		}
		w.initialPending = false
		snap := w.initial
		w.mu.Unlock()
		if snap.Err != nil && snap.Instances == nil {
			return nil, snap.Err
		}
		return convertInstances(snap.Instances), nil
	}
	w.mu.Unlock()

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.closed:
		return nil, errors.New("naming/registry: watcher closed")
	case snap, ok := <-w.sub.Updates():
		if !ok {
			return nil, errors.New("naming/registry: subscription closed")
		}
		if snap.Err != nil && snap.Instances == nil {
			return nil, snap.Err
		}
		return convertInstances(snap.Instances), nil
	}
}

func (w *watcherAdapter) Close() error {
	w.closeOnce.Do(func() {
		close(w.closed)
		if w.parent != nil {
			w.parent.mu.Lock()
			delete(w.parent.watchers, w)
			w.parent.mu.Unlock()
		}
		w.sub.Close()
	})
	return nil
}

func toRegistryInstance(inst naming.Instance, namespace string) base.Instance {
	var regAt time.Time
	if inst.RegisterTime > 0 {
		regAt = time.Unix(inst.RegisterTime, 0)
	}
	status := string(inst.Status)
	if status == "" {
		status = string(naming.StatusUp)
	}
	weight := inst.Weight
	if weight <= 0 {
		weight = naming.DefaultWeight
	}
	return base.Instance{
		Scope: base.Scope{
			Namespace: namespace,
			Protocol:  base.GRPC,
			Name:      inst.ServiceName,
		},
		ID:           inst.ID,
		Address:      inst.Address,
		Version:      inst.Version,
		Status:       status,
		Weight:       weight,
		RegisteredAt: regAt,
		Env:          inst.Env,
		Tags:         slices.Clone(inst.Tags),
		Properties:   maps.Clone(inst.Metadata),
	}
}

func fromRegistryInstance(inst base.Instance) naming.Instance {
	var regTime int64
	if !inst.RegisteredAt.IsZero() {
		regTime = inst.RegisteredAt.Unix()
	}
	return naming.Instance{
		ID:           inst.ID,
		ServiceName:  inst.Name,
		Address:      inst.Address,
		Version:      inst.Version,
		Env:          inst.Env,
		Weight:       inst.Weight,
		Status:       naming.Status(inst.Status),
		Tags:         slices.Clone(inst.Tags),
		Metadata:     maps.Clone(inst.Properties),
		RegisterTime: regTime,
	}
}

func convertInstances(src []base.Instance) []naming.Instance {
	out := make([]naming.Instance, 0, len(src))
	for _, item := range src {
		out = append(out, fromRegistryInstance(item))
	}
	return out
}

func generateInstanceID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("inst-%d", time.Now().UnixNano())
	}
	b[6] = (b[6] & 0x0f) | 0x40
	b[8] = (b[8] & 0x3f) | 0x80
	return fmt.Sprintf("%s-%s-%s-%s-%s",
		hex.EncodeToString(b[0:4]),
		hex.EncodeToString(b[4:6]),
		hex.EncodeToString(b[6:8]),
		hex.EncodeToString(b[8:10]),
		hex.EncodeToString(b[10:16]),
	)
}
