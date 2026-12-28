package etcd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/endpoint"
	"github.com/goairix/rpc/metadata"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/codes"
	grpcResolver "google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

// WeightAddrInfo holds the weight information for a resolver address.
type WeightAddrInfo = endpoint.WeightAddrInfo

type resolverClient interface {
	Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	Get(
		context.Context,
		string,
		...clientv3.OpOption,
	) (*clientv3.GetResponse, error)
}

// GetWeightFromAddr extracts the weight from a legacy resolver address.
// Deprecated: use endpoint.GetWeightFromEndpoint.
func GetWeightFromAddr(addr grpcResolver.Address) int { return endpoint.GetWeightFromAddr(addr) }

// GetWeightFromEndpoint extracts the load-balancing weight from an endpoint.
func GetWeightFromEndpoint(ep grpcResolver.Endpoint) int { return endpoint.GetWeightFromEndpoint(ep) }

// WithWeight returns a legacy address carrying the supplied weight.
// Deprecated: use endpoint.WithEndpointWeight.
func WithWeight(addr grpcResolver.Address, weight int) grpcResolver.Address {
	return endpoint.WithWeight(addr, weight)
}

// WithEndpointWeight returns an endpoint carrying the supplied weight.
func WithEndpointWeight(ep grpcResolver.Endpoint, weight int) grpcResolver.Endpoint {
	return endpoint.WithEndpointWeight(ep, weight)
}

// GetMetadataFromEndpoint extracts the service metadata from an endpoint.
func GetMetadataFromEndpoint(ep grpcResolver.Endpoint) (metadata.ServiceMetadata, bool) {
	return endpoint.GetMetadataFromEndpoint(ep)
}

// WithEndpointMetadata returns an endpoint carrying the supplied service metadata.
func WithEndpointMetadata(ep grpcResolver.Endpoint, meta metadata.ServiceMetadata) grpcResolver.Endpoint {
	return endpoint.WithEndpointMetadata(ep, meta)
}

// etcd resolver implements grpc resolver.Resolver
type resolver struct {
	kv        resolverClient
	target    grpcResolver.Target
	cc        grpcResolver.ClientConn
	store     sync.Map // Address -> metadata.ServiceMetadata（当前活跃地址视图）
	instances map[string]metadata.ServiceMetadata
	namespace string
	stopCh    chan struct{}
	rn        chan struct{} // rn channel is used by ResolveNow() to force an immediate resolution of the target.
	t         *time.Ticker
	cancel    context.CancelFunc
	watchDone chan struct{}
	closeOnce sync.Once
}

const (
	resolverWatchRetryInitialDelay = 100 * time.Millisecond
	resolverWatchRetryMaxDelay     = 5 * time.Second
)

func (r *resolver) ensureInstances() {
	if r.instances == nil {
		r.instances = make(map[string]metadata.ServiceMetadata)
	}
}

func resolverInstanceKey(rawKey []byte, meta metadata.ServiceMetadata) string {
	if len(rawKey) > 0 {
		return string(rawKey)
	}
	if meta.InstanceID != "" {
		return meta.InstanceID
	}
	return meta.Address
}

func (r *resolver) watch(ctx context.Context) {
	prefix := fmt.Sprintf("/%s/%s/", r.namespace, r.target.Endpoint())
	retryDelay := resolverWatchRetryInitialDelay

	for {
		revision, err := r.resolveNow(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.cc.ReportError(err)
			if !r.waitToRetry(ctx, retryDelay) {
				return
			}
			retryDelay = nextResolverWatchRetryDelay(retryDelay)
			continue
		}

		rch := r.kv.Watch(
			ctx,
			prefix,
			clientv3.WithPrefix(),
			clientv3.WithRev(revision+1),
		)
		restart := false
		for !restart {
			select {
			case <-ctx.Done():
				return
			case <-r.rn:
				latestRevision, resolveErr := r.resolveNow(ctx)
				if resolveErr != nil {
					if ctx.Err() != nil {
						return
					}
					r.cc.ReportError(resolveErr)
					continue
				}
				if latestRevision > revision {
					revision = latestRevision
				}
			case <-r.t.C:
				latestRevision, resolveErr := r.resolveNow(ctx)
				if resolveErr != nil {
					if ctx.Err() != nil {
						return
					}
					r.cc.ReportError(resolveErr)
					continue
				}
				if latestRevision > revision {
					revision = latestRevision
				}
			case <-r.stopCh:
				return
			case response, ok := <-rch:
				if !ok {
					restart = true
					continue
				}
				if response.Canceled {
					if ctx.Err() != nil {
						return
					}
					watchErr := response.Err()
					if response.CompactRevision == 0 &&
						!isRetriableResolverWatchError(watchErr) {
						r.cc.ReportError(watchErr)
						return
					}
					if watchErr != nil {
						r.cc.ReportError(watchErr)
					}
					restart = true
					continue
				}

				retryDelay = resolverWatchRetryInitialDelay
				snapshotRevision := revision
				changed := false
				for _, event := range response.Events {
					eventRevision := event.Kv.ModRevision
					if eventRevision != 0 &&
						eventRevision <= snapshotRevision {
						continue
					}
					if r.applyWatchEvent(event) {
						changed = true
					}
					if eventRevision > revision {
						revision = eventRevision
					}
				}
				if changed {
					r.syncStoreFromInstances()
					r.updateTargetState()
				}
			}
		}

		if !r.waitToRetry(ctx, retryDelay) {
			return
		}
		retryDelay = nextResolverWatchRetryDelay(retryDelay)
	}
}

func isRetriableResolverWatchError(err error) bool {
	return isRetriableWatchError(err)
}

func isRetriableWatchError(err error) bool {
	if err == nil ||
		errors.Is(err, rpctypes.ErrCompacted) ||
		errors.Is(err, rpctypes.ErrFutureRev) {
		return true
	}
	switch status.Code(err) {
	case codes.Canceled,
		codes.Unknown,
		codes.DeadlineExceeded,
		codes.ResourceExhausted,
		codes.Aborted,
		codes.Internal,
		codes.Unavailable:
		return true
	default:
		return false
	}
}

func (r *resolver) waitToRetry(
	ctx context.Context,
	delay time.Duration,
) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-r.stopCh:
		return false
	case <-timer.C:
		return true
	}
}

func nextResolverWatchRetryDelay(delay time.Duration) time.Duration {
	delay *= 2
	if delay > resolverWatchRetryMaxDelay {
		return resolverWatchRetryMaxDelay
	}
	return delay
}

func (r *resolver) handleWatchEvent(event *clientv3.Event) {
	if r.applyWatchEvent(event) {
		r.syncStoreFromInstances()
		r.updateTargetState()
	}
}

func (r *resolver) applyWatchEvent(event *clientv3.Event) bool {
	r.ensureInstances()
	switch event.Type {
	case mvccpb.PUT:
		var serviceMetadata metadata.ServiceMetadata
		if err := serviceMetadata.Unmarshal(event.Kv.Value); err != nil {
			return false
		}
		key := resolverInstanceKey(event.Kv.Key, serviceMetadata)
		if serviceMetadata.Status == metadata.ServiceStatusUp {
			r.instances[key] = serviceMetadata
		} else {
			delete(r.instances, key)
		}
		return true
	case mvccpb.DELETE:
		rawKey := string(event.Kv.Key)
		if _, exists := r.instances[rawKey]; exists {
			delete(r.instances, rawKey)
			return true
		}
		// 兼容测试或未带完整前缀 key 的旧事件：精确匹配末尾段 /<instanceID>
		deleted := false
		for key, meta := range r.instances {
			if meta.InstanceID != "" &&
				(rawKey == meta.InstanceID || strings.HasSuffix(rawKey, "/"+meta.InstanceID)) {
				delete(r.instances, key)
				deleted = true
				break
			}
		}
		return deleted
	}
	return false
}

func (r *resolver) resolveNow(ctx context.Context) (int64, error) {
	prefix := fmt.Sprintf("/%s/%s/", r.namespace, r.target.Endpoint())
	resp, err := r.kv.Get(ctx, prefix, clientv3.WithPrefix())
	if err != nil {
		return 0, fmt.Errorf("resolve etcd service snapshot: %w", err)
	}

	nextInstances := make(map[string]metadata.ServiceMetadata, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var serviceMetadata metadata.ServiceMetadata
		if err := serviceMetadata.Unmarshal(kv.Value); err != nil {
			log.Printf("resolveNow unmarshal error: %v", err)
			continue
		}
		if serviceMetadata.Status == metadata.ServiceStatusUp {
			key := resolverInstanceKey(kv.Key, serviceMetadata)
			nextInstances[key] = serviceMetadata
		}
	}

	r.instances = nextInstances
	r.syncStoreFromInstances()
	r.updateTargetState()
	if resp.Header == nil {
		return 0, nil
	}
	return resp.Header.Revision, nil
}

// syncStoreFromInstances 将按实例键存储的活跃实例聚合为按 Address 索引的视图。
// 同地址存在多个活跃实例（如滚动重启短暂重叠）时，优先保留 RegisterTime 更新的实例。
func (r *resolver) syncStoreFromInstances() {
	activeByAddr := make(map[string]metadata.ServiceMetadata, len(r.instances))
	for _, meta := range r.instances {
		if existing, ok := activeByAddr[meta.Address]; !ok ||
			meta.RegisterTime > existing.RegisterTime ||
			(meta.RegisterTime == existing.RegisterTime && meta.InstanceID > existing.InstanceID) {
			activeByAddr[meta.Address] = meta
		}
	}

	r.store.Range(func(key, _ any) bool {
		if _, ok := activeByAddr[key.(string)]; !ok {
			r.store.Delete(key)
		}
		return true
	})
	for address, meta := range activeByAddr {
		r.store.Store(address, meta)
	}
}

func (r *resolver) updateTargetState() {
	type addrMeta struct {
		addr string
		meta metadata.ServiceMetadata
	}
	var items []addrMeta
	r.store.Range(func(key, value any) bool {
		items = append(items, addrMeta{
			addr: key.(string),
			meta: value.(metadata.ServiceMetadata),
		})
		return true
	})
	slices.SortFunc(items, func(a, b addrMeta) int {
		return strings.Compare(a.addr, b.addr)
	})

	endpoints := make([]grpcResolver.Endpoint, 0, len(items))
	for _, item := range items {
		ep := grpcResolver.Endpoint{
			Addresses: []grpcResolver.Address{{Addr: item.addr}},
		}
		ep = WithEndpointWeight(ep, item.meta.Weight)
		ep = WithEndpointMetadata(ep, item.meta)
		endpoints = append(endpoints, ep)
	}
	_ = r.cc.UpdateState(grpcResolver.State{Endpoints: endpoints})
}

// ResolveNow will be called by gRPC to try to resolve the target name
// again. It's just a hint, resolver can ignore this if it's not necessary.
func (r *resolver) ResolveNow(opt grpcResolver.ResolveNowOptions) {
	select {
	case r.rn <- struct{}{}:
	default:
	}
}

// Close closes the resolver.
func (r *resolver) Close() {
	r.closeOnce.Do(func() {
		r.t.Stop()
		r.cancel()
		close(r.stopCh)
		<-r.watchDone
	})
}
