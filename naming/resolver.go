package naming

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/endpoint"
	grpcResolver "google.golang.org/grpc/resolver"
)

const (
	defaultResolverScheme  = "goairix"
	defaultResyncInterval  = 2 * time.Hour
	minResolveNowInterval  = time.Second
	resyncTimeout          = 10 * time.Second
	watchRetryInitialDelay = 100 * time.Millisecond
	watchRetryMaxDelay     = 5 * time.Second
)

// ResolverOption 配置通用 gRPC ResolverBuilder。
type ResolverOption func(*resolverBuilder)

// WithScheme 设置自定义 resolver scheme（默认 "goairix"）。
func WithScheme(scheme string) ResolverOption {
	return func(b *resolverBuilder) {
		if s := strings.TrimSpace(scheme); s != "" {
			b.scheme = s
		}
	}
}

// WithFilter 追加实例过滤条件（全部返回 true 才参与负载均衡）。
func WithFilter(filters ...InstanceFilter) ResolverOption {
	return func(b *resolverBuilder) {
		for _, f := range filters {
			if f != nil {
				b.filters = append(b.filters, f)
			}
		}
	}
}

// WithResyncInterval 设置定时全量同步兜底间隔（<= 0 表示关闭定时同步）。
func WithResyncInterval(d time.Duration) ResolverOption {
	return func(b *resolverBuilder) {
		b.resyncInterval = d
	}
}

// WithLogger 设置 resolver 内部日志器。
func WithLogger(log *slog.Logger) ResolverOption {
	return func(b *resolverBuilder) {
		b.logger = log
	}
}

type resolverBuilder struct {
	discovery      Discovery
	scheme         string
	filters        []InstanceFilter
	resyncInterval time.Duration
	logger         *slog.Logger
}

// NewResolverBuilder 创建连接级 gRPC resolver.Builder（不调用进程全局 resolver.Register）。
// 调用方通过 grpc.WithResolvers 绑定到单个 ClientConn。
func NewResolverBuilder(d Discovery, opts ...ResolverOption) (grpcResolver.Builder, error) {
	if d == nil {
		return nil, errors.New("naming: nil discovery")
	}
	b := &resolverBuilder{
		discovery:      d,
		scheme:         defaultResolverScheme,
		resyncInterval: defaultResyncInterval,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(b)
		}
	}
	return b, nil
}

func (b *resolverBuilder) Scheme() string {
	return b.scheme
}

func (b *resolverBuilder) Build(
	target grpcResolver.Target,
	cc grpcResolver.ClientConn,
	_ grpcResolver.BuildOptions,
) (grpcResolver.Resolver, error) {
	serviceName := target.Endpoint()
	if err := ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &discoveryResolver{
		discovery:      b.discovery,
		serviceName:    serviceName,
		cc:             cc,
		filters:        slices.Clone(b.filters),
		resyncInterval: b.resyncInterval,
		logger:         b.logger,
		rn:             make(chan struct{}, 1),
		cancel:         cancel,
		done:           make(chan struct{}),
	}
	go func() {
		defer close(r.done)
		r.run(ctx)
	}()
	return r, nil
}

type discoveryResolver struct {
	discovery      Discovery
	serviceName    string
	cc             grpcResolver.ClientConn
	filters        []InstanceFilter
	resyncInterval time.Duration
	logger         *slog.Logger
	rn             chan struct{}
	cancel         context.CancelFunc
	done           chan struct{}
	closeOnce      sync.Once
}

func (r *discoveryResolver) ResolveNow(grpcResolver.ResolveNowOptions) {
	select {
	case r.rn <- struct{}{}:
	default:
	}
}

func (r *discoveryResolver) Close() {
	r.closeOnce.Do(func() {
		r.cancel()
		<-r.done
	})
}

type watchEvent struct {
	instances []Instance
	err       error
}

func (r *discoveryResolver) run(ctx context.Context) {
	var ticker *time.Ticker
	var tickCh <-chan time.Time
	if r.resyncInterval > 0 {
		ticker = time.NewTicker(r.resyncInterval)
		defer ticker.Stop()
		tickCh = ticker.C
	}

	retryDelay := watchRetryInitialDelay
	for {
		if ctx.Err() != nil {
			return
		}
		received, shouldRetry := r.runWatchSession(ctx, tickCh)
		if !shouldRetry || ctx.Err() != nil {
			return
		}
		if received {
			retryDelay = watchRetryInitialDelay
		}
		if !waitRetry(ctx, retryDelay) {
			return
		}
		retryDelay = nextRetryDelay(retryDelay)
	}
}

func (r *discoveryResolver) runWatchSession(ctx context.Context, tickCh <-chan time.Time) (received bool, shouldRetry bool) {
	watchCtx, watchCancel := context.WithCancel(ctx)
	defer watchCancel()

	watcher, err := r.discovery.Watch(watchCtx, r.serviceName)
	if err != nil {
		if ctx.Err() != nil {
			return false, false
		}
		r.reportError(fmt.Errorf("watch %s: %w", r.serviceName, err))
		return false, true
	}

	events := make(chan watchEvent, 1)
	readerDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		for {
			insts, nextErr := watcher.Next(watchCtx)
			if nextErr != nil {
				select {
				case events <- watchEvent{err: nextErr}:
				case <-watchCtx.Done():
				}
				return
			}
			select {
			case events <- watchEvent{instances: insts}:
			case <-watchCtx.Done():
				return
			}
		}
	}()
	defer func() {
		watchCancel()
		_ = watcher.Close()
		<-readerDone
	}()

	var lastResolveNow time.Time
	for {
		select {
		case <-ctx.Done():
			return received, false
		case <-r.rn:
			now := time.Now()
			if !lastResolveNow.IsZero() && now.Sub(lastResolveNow) < minResolveNowInterval {
				continue
			}
			lastResolveNow = now
			r.resync(ctx)
		case <-tickCh:
			r.resync(ctx)
		case ev := <-events:
			if ev.err != nil {
				if ctx.Err() != nil {
					return received, false
				}
				r.reportError(fmt.Errorf("watch stream %s: %w", r.serviceName, ev.err))
				return received, true
			}
			received = true
			r.publish(ev.instances)
		}
	}
}

func (r *discoveryResolver) resync(ctx context.Context) {
	resyncCtx, cancel := context.WithTimeout(ctx, resyncTimeout)
	defer cancel()
	instances, err := r.discovery.GetInstances(resyncCtx, r.serviceName)
	if err != nil {
		if ctx.Err() == nil {
			r.reportError(fmt.Errorf("resync %s: %w", r.serviceName, err))
		}
		return
	}
	r.publish(instances)
}

func (r *discoveryResolver) publish(instances []Instance) {
	byAddr := make(map[string]Instance, len(instances))
	for _, inst := range instances {
		if inst.Status != StatusUp || inst.Address == "" {
			continue
		}
		if !r.matchesFilters(inst) {
			continue
		}
		if existing, ok := byAddr[inst.Address]; !ok ||
			inst.RegisterTime > existing.RegisterTime ||
			(inst.RegisterTime == existing.RegisterTime && inst.ID > existing.ID) {
			byAddr[inst.Address] = inst
		}
	}

	addrs := make([]string, 0, len(byAddr))
	for addr := range byAddr {
		addrs = append(addrs, addr)
	}
	slices.Sort(addrs)

	endpoints := make([]grpcResolver.Endpoint, 0, len(addrs))
	for _, addr := range addrs {
		inst := byAddr[addr]
		weight := inst.Weight
		if weight <= 0 {
			weight = DefaultWeight
		}
		ep := grpcResolver.Endpoint{
			Addresses: []grpcResolver.Address{{Addr: addr}},
		}
		ep = endpoint.WithEndpointWeight(ep, weight)
		ep = endpoint.WithEndpointMetadata(ep, endpoint.Metadata{
			ID:           inst.ID,
			ServiceName:  inst.ServiceName,
			Address:      inst.Address,
			Version:      inst.Version,
			Env:          inst.Env,
			Weight:       weight,
			Status:       string(inst.Status),
			Tags:         inst.Tags,
			Properties:   inst.Metadata,
			RegisterTime: inst.RegisterTime,
		})
		endpoints = append(endpoints, ep)
	}

	if err := r.cc.UpdateState(grpcResolver.State{Endpoints: endpoints}); err != nil && len(endpoints) > 0 {
		if r.logger != nil {
			r.logger.Warn("naming resolver UpdateState error",
				slog.String("service", r.serviceName),
				slog.String("error", err.Error()),
			)
		}
	}
}

func (r *discoveryResolver) matchesFilters(inst Instance) bool {
	for _, f := range r.filters {
		if !f(inst) {
			return false
		}
	}
	return true
}

func (r *discoveryResolver) reportError(err error) {
	if r.logger != nil {
		r.logger.Warn("naming resolver error", slog.String("service", r.serviceName), slog.String("error", err.Error()))
	}
	r.cc.ReportError(err)
}

func waitRetry(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

func nextRetryDelay(delay time.Duration) time.Duration {
	delay *= 2
	if delay > watchRetryMaxDelay {
		return watchRetryMaxDelay
	}
	return delay
}
