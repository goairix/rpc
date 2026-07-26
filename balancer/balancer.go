package balancer

import (
	"sync"

	"github.com/dysodeng/rpc/naming/etcd"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/endpointsharding"
	"google.golang.org/grpc/balancer/pickfirst/pickfirstleaf"
	"google.golang.org/grpc/connectivity"
	grpcResolver "google.golang.org/grpc/resolver"
)

const Name = "weighted_round_robin"

func init() {
	balancer.Register(newBuilder())
}

func newBuilder() balancer.Builder {
	return &weightedBuilder{}
}

type weightedBuilder struct{}

func (*weightedBuilder) Name() string {
	return Name
}

func (*weightedBuilder) Build(
	cc balancer.ClientConn,
	opts balancer.BuildOptions,
) balancer.Balancer {
	weighted := &weightedBalancer{ClientConn: cc}
	weighted.child = endpointsharding.NewBalancer(
		weighted,
		opts,
		balancer.Get(pickfirstleaf.Name).Build,
		endpointsharding.Options{},
	)
	return weighted
}

type weightedBalancer struct {
	balancer.ClientConn
	child balancer.Balancer
}

func (b *weightedBalancer) UpdateClientConnState(
	state balancer.ClientConnState,
) error {
	state.ResolverState.Endpoints = normalizeResolverEndpoints(
		state.ResolverState,
	)
	state.ResolverState.Addresses = nil
	return b.child.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: pickfirstleaf.EnableHealthListener(
			state.ResolverState,
		),
	})
}

func normalizeResolverEndpoints(
	state grpcResolver.State,
) []grpcResolver.Endpoint {
	if state.Endpoints != nil {
		return state.Endpoints
	}

	endpoints := make([]grpcResolver.Endpoint, 0, len(state.Addresses))
	for _, addr := range state.Addresses {
		endpoint := grpcResolver.Endpoint{
			Addresses: []grpcResolver.Address{addr},
		}
		endpoint = etcd.WithEndpointWeight(
			endpoint,
			etcd.GetWeightFromEndpoint(endpoint),
		)
		endpoints = append(endpoints, endpoint)
	}
	return endpoints
}

func (b *weightedBalancer) UpdateState(state balancer.State) {
	childStates := endpointsharding.ChildStatesFromPicker(state.Picker)
	items := make([]*weightedItem, 0, len(childStates))
	for _, child := range childStates {
		if child.State.ConnectivityState == connectivity.Ready &&
			child.State.Picker != nil {
			weight := etcd.GetWeightFromEndpoint(child.Endpoint)
			items = append(items, &weightedItem{
				picker:          child.State.Picker,
				weight:          weight,
				effectiveWeight: weight,
			})
		}
	}

	if len(items) > 0 {
		b.ClientConn.UpdateState(balancer.State{
			ConnectivityState: connectivity.Ready,
			Picker:            &weightedPicker{items: items},
		})
		return
	}
	b.ClientConn.UpdateState(state)
}

func (b *weightedBalancer) ResolverError(err error) {
	b.child.ResolverError(err)
}

func (b *weightedBalancer) UpdateSubConnState(
	balancer.SubConn,
	balancer.SubConnState,
) {
}

func (b *weightedBalancer) Close() {
	b.child.Close()
}

type weightedItem struct {
	picker          balancer.Picker
	weight          int
	effectiveWeight int
	currentWeight   int
}

type weightedPicker struct {
	mu    sync.Mutex
	items []*weightedItem
}

func (p *weightedPicker) Pick(
	info balancer.PickInfo,
) (balancer.PickResult, error) {
	p.mu.Lock()

	if len(p.items) == 0 {
		p.mu.Unlock()
		return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
	}

	totalWeight := 0
	var best *weightedItem
	for _, item := range p.items {
		totalWeight += item.effectiveWeight
		item.currentWeight += item.effectiveWeight
		if best == nil || item.currentWeight > best.currentWeight {
			best = item
		}
	}

	best.currentWeight -= totalWeight
	picker := best.picker
	p.mu.Unlock()
	return picker.Pick(info)
}
