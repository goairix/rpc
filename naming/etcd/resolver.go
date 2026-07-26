package etcd

import (
	"context"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/dysodeng/rpc/metadata"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
)

// weightAttributeKey is the key used to store load-balancing weight.
type weightAttributeKey struct{}

// WeightAddrInfo holds the weight information for a resolver address.
type WeightAddrInfo struct {
	Weight int
}

const defaultWeight = 100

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
	kv        *clientv3.Client
	target    grpcResolver.Target
	cc        grpcResolver.ClientConn
	store     sync.Map
	namespace string
	stopCh    chan struct{}
	rn        chan struct{} // rn channel is used by ResolveNow() to force an immediate resolution of the target.
	t         *time.Ticker
}

func (r *resolver) watch(ctx context.Context) {
	prefix := fmt.Sprintf("/%s/%s/", r.namespace, r.target.Endpoint())
	rch := r.kv.Watch(ctx, prefix, clientv3.WithPrefix())
	for {
		select {
		case <-r.rn:
			r.resolveNow()
		case <-r.t.C:
			r.ResolveNow(grpcResolver.ResolveNowOptions{})
		case <-r.stopCh:
			return
		case keyWatchCh := <-rch:
			for _, event := range keyWatchCh.Events {
				r.handleWatchEvent(event)
			}
		}
	}
}

func (r *resolver) handleWatchEvent(event *clientv3.Event) {
	switch event.Type {
	case mvccpb.PUT:
		var serviceMetadata metadata.ServiceMetadata
		if err := serviceMetadata.Unmarshal(event.Kv.Value); err != nil {
			return
		}
		if serviceMetadata.Status == metadata.ServiceStatusUp {
			log.Printf("put service: %s, address: %s", serviceMetadata.ServiceName, serviceMetadata.Address)
			r.store.Store(serviceMetadata.Address, serviceMetadata)
		} else {
			log.Printf("service %s status is %s, removing address: %s", serviceMetadata.ServiceName, serviceMetadata.Status, serviceMetadata.Address)
			r.store.Delete(serviceMetadata.Address)
		}
		r.updateTargetState()
	case mvccpb.DELETE:
		r.store.Range(func(key, value any) bool {
			meta, ok := value.(metadata.ServiceMetadata)
			if ok && strings.HasSuffix(string(event.Kv.Key), meta.InstanceID) {
				r.store.Delete(key)
				log.Printf("delete service: %s, address: %s", meta.ServiceName, meta.Address)
				return false
			}
			return true
		})
		r.updateTargetState()
	}
}

func (r *resolver) resolveNow() {
	prefix := fmt.Sprintf("/%s/%s/", r.namespace, r.target.Endpoint())
	resp, err := r.kv.Get(context.Background(), prefix, clientv3.WithPrefix())
	if err == nil {
		for _, kv := range resp.Kvs {
			var serviceMetadata metadata.ServiceMetadata
			err = serviceMetadata.Unmarshal(kv.Value)
			if err != nil {
				log.Printf("resolveNow error: %s", err.Error())
				continue
			}
			if serviceMetadata.Status != metadata.ServiceStatusUp {
				switch serviceMetadata.Status {
				case metadata.ServiceStatusDown:
					log.Printf("resolveNow service %s is down", serviceMetadata.ServiceName)
				case metadata.ServiceStatusStopping:
					log.Printf("resolveNow service %s is stopping", serviceMetadata.ServiceName)
				case metadata.ServiceStatusStarting:
					log.Printf("resolveNow service %s is starting", serviceMetadata.ServiceName)
				}
				r.store.Delete(serviceMetadata.Address)
				continue
			}
			log.Printf("resolveNow serviceMetadata: %s", serviceMetadata.String())
			r.store.Store(serviceMetadata.Address, serviceMetadata)
		}
	}
	r.updateTargetState()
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
	r.t.Stop()
	close(r.stopCh)
}
