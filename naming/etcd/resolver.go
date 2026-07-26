package etcd

import (
	"context"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/dysodeng/rpc/metadata"
	"go.etcd.io/etcd/api/v3/mvccpb"
	"go.etcd.io/etcd/api/v3/v3rpc/rpctypes"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/attributes"
	"google.golang.org/grpc/codes"
	grpcResolver "google.golang.org/grpc/resolver"
	"google.golang.org/grpc/status"
)

// weightAttributeKey is the key used to store load-balancing weight.
type weightAttributeKey struct{}

// WeightAddrInfo holds the weight information for a resolver address.
type WeightAddrInfo struct {
	Weight int
}

const defaultWeight = 100

type resolverClient interface {
	Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	Get(
		context.Context,
		string,
		...clientv3.OpOption,
	) (*clientv3.GetResponse, error)
}

// GetWeightFromAddr extracts the weight from a legacy resolver address.
// Deprecated: use GetWeightFromEndpoint.
func GetWeightFromAddr(addr grpcResolver.Address) int {
	return getWeight(addr.Attributes)
}

// GetWeightFromEndpoint extracts the load-balancing weight from an endpoint.
func GetWeightFromEndpoint(endpoint grpcResolver.Endpoint) int {
	if endpoint.Attributes.Value(weightAttributeKey{}) == nil &&
		len(endpoint.Addresses) == 1 {
		return getWeight(endpoint.Addresses[0].Attributes)
	}
	return getWeight(endpoint.Attributes)
}

func getWeight(attrs *attributes.Attributes) int {
	v := attrs.Value(weightAttributeKey{})
	if v == nil {
		return defaultWeight
	}
	wi, ok := v.(WeightAddrInfo)
	if !ok {
		return defaultWeight
	}
	if wi.Weight <= 0 {
		return defaultWeight
	}
	return wi.Weight
}

// WithWeight returns a legacy address carrying the supplied weight.
// Deprecated: use WithEndpointWeight.
func WithWeight(addr grpcResolver.Address, weight int) grpcResolver.Address {
	addr.Attributes = addr.Attributes.WithValue(
		weightAttributeKey{},
		WeightAddrInfo{Weight: weight},
	)
	return addr
}

// WithEndpointWeight returns an endpoint carrying the supplied weight.
func WithEndpointWeight(
	endpoint grpcResolver.Endpoint,
	weight int,
) grpcResolver.Endpoint {
	endpoint.Attributes = endpoint.Attributes.WithValue(
		weightAttributeKey{},
		WeightAddrInfo{Weight: weight},
	)
	return endpoint
}

// etcd resolver implements grpc resolver.Resolver
type resolver struct {
	kv        resolverClient
	target    grpcResolver.Target
	cc        grpcResolver.ClientConn
	store     sync.Map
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
		r.updateTargetState()
	}
}

func (r *resolver) applyWatchEvent(event *clientv3.Event) bool {
	switch event.Type {
	case mvccpb.PUT:
		var serviceMetadata metadata.ServiceMetadata
		if err := serviceMetadata.Unmarshal(event.Kv.Value); err != nil {
			return false
		}
		if serviceMetadata.Status == metadata.ServiceStatusUp {
			r.store.Store(serviceMetadata.Address, serviceMetadata)
		} else {
			r.store.Delete(serviceMetadata.Address)
		}
		return true
	case mvccpb.DELETE:
		deleted := false
		r.store.Range(func(key, value any) bool {
			meta, ok := value.(metadata.ServiceMetadata)
			if ok && strings.HasSuffix(string(event.Kv.Key), meta.InstanceID) {
				r.store.Delete(key)
				deleted = true
				return false
			}
			return true
		})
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

	resolved := make(map[string]metadata.ServiceMetadata, len(resp.Kvs))
	for _, kv := range resp.Kvs {
		var serviceMetadata metadata.ServiceMetadata
		if err := serviceMetadata.Unmarshal(kv.Value); err != nil {
			log.Printf("resolveNow unmarshal error: %v", err)
			continue
		}
		if serviceMetadata.Status == metadata.ServiceStatusUp {
			resolved[serviceMetadata.Address] = serviceMetadata
		}
	}

	r.store.Range(func(key, _ any) bool {
		if _, ok := resolved[key.(string)]; !ok {
			r.store.Delete(key)
		}
		return true
	})
	for address, serviceMetadata := range resolved {
		r.store.Store(address, serviceMetadata)
	}
	r.updateTargetState()
	if resp.Header == nil {
		return 0, nil
	}
	return resp.Header.Revision, nil
}

func (r *resolver) updateTargetState() {
	var endpoints []grpcResolver.Endpoint
	r.store.Range(func(key, value any) bool {
		meta := value.(metadata.ServiceMetadata)
		endpoint := WithEndpointWeight(grpcResolver.Endpoint{
			Addresses: []grpcResolver.Address{{Addr: key.(string)}},
		}, meta.Weight)
		endpoints = append(endpoints, endpoint)
		return true
	})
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
