// Package registry 提供将 github.com/goairix/registry 适配为 github.com/goairix/rpc/naming 接口的薄适配器子模块。
package registry

import (
	"context"
	"errors"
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
	var ropts naming.RegisterOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ropts)
		}
	}
	var baseOpts []base.RegisterOption
	if ropts.OnChange != nil {
		cb := ropts.OnChange
		baseOpts = append(baseOpts, base.WithOnChange(func(updated base.Instance) {
			cb(fromRegistryInstance(updated))
		}))
	}
	baseInst := toRegistryInstance(inst, a.namespace)
	reg, err := a.inner.Register(ctx, baseInst, baseOpts...)
	if err != nil {
		return nil, err
	}
	return &registrationAdapter{
		inner:     reg,
		namespace: a.namespace,
		inst:      inst.Clone(),
	}, nil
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
	r.mu.Lock()
	r.inst = inst.Clone()
	r.mu.Unlock()
	return r.inner.Update(ctx, toRegistryInstance(inst, r.namespace))
}

func (r *registrationAdapter) Deregister(ctx context.Context) error {
	return r.inner.Revoke(ctx)
}

type discoveryAdapter struct {
	inner     base.Discovery
	namespace string
}

func (d *discoveryAdapter) GetInstances(ctx context.Context, serviceName string) ([]naming.Instance, error) {
	if d.inner == nil {
		return nil, errors.New("naming/registry: nil discovery")
	}
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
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
	sub, err := d.inner.Subscribe(ctx, base.Scope{
		Namespace: d.namespace,
		Protocol:  base.GRPC,
		Name:      serviceName,
	})
	if err != nil {
		return nil, err
	}
	initial := sub.Initial()
	return &watcherAdapter{
		sub:            sub,
		initialPending: true,
		initial:        initial,
		closed:         make(chan struct{}),
	}, nil
}

func (d *discoveryAdapter) Close() error {
	if c, ok := d.inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

type watcherAdapter struct {
	sub            base.Subscription
	mu             sync.Mutex
	initialPending bool
	initial        base.Snapshot
	closed         chan struct{}
	closeOnce      sync.Once
}

func (w *watcherAdapter) Next(ctx context.Context) ([]naming.Instance, error) {
	w.mu.Lock()
	if w.initialPending {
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
