package balancer

import (
	"sync"

	"github.com/dysodeng/rpc/naming/etcd"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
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
	_ balancer.BuildOptions,
) balancer.Balancer {
	return &weightedBalancer{
		cc:        cc,
		subConns:  grpcResolver.NewAddressMap(),
		bySubConn: make(map[balancer.SubConn]*weightedSubConn),
	}
}

type weightedSubConn struct {
	addr  grpcResolver.Address
	sc    balancer.SubConn
	state connectivity.State
	err   error
}

type weightedBalancer struct {
	cc          balancer.ClientConn
	subConns    *grpcResolver.AddressMap
	bySubConn   map[balancer.SubConn]*weightedSubConn
	resolverErr error
}

func (b *weightedBalancer) UpdateClientConnState(state balancer.ClientConnState) error {
	seen := grpcResolver.NewAddressMap()
	for _, addr := range state.ResolverState.Addresses {
		seen.Set(addr, nil)
		if value, ok := b.subConns.Get(addr); ok {
			value.(*weightedSubConn).addr = addr
			continue
		}

		entry := &weightedSubConn{
			addr:  addr,
			state: connectivity.Idle,
		}
		var sc balancer.SubConn
		newSC, err := b.cc.NewSubConn(
			[]grpcResolver.Address{addr},
			balancer.NewSubConnOptions{
				HealthCheckEnabled: true,
				StateListener: func(state balancer.SubConnState) {
					b.updateSubConnState(sc, state)
				},
			},
		)
		if err != nil {
			continue
		}
		sc = newSC
		entry.sc = sc
		b.subConns.Set(addr, entry)
		b.bySubConn[sc] = entry
		sc.Connect()
	}

	for _, addr := range b.subConns.Keys() {
		if _, ok := seen.Get(addr); ok {
			continue
		}
		value, _ := b.subConns.Get(addr)
		entry := value.(*weightedSubConn)
		delete(b.bySubConn, entry.sc)
		b.subConns.Delete(addr)
		entry.sc.Shutdown()
	}

	b.resolverErr = nil
	b.publishState()
	if len(state.ResolverState.Addresses) == 0 {
		return balancer.ErrBadResolverState
	}
	return nil
}

func (b *weightedBalancer) updateSubConnState(
	sc balancer.SubConn,
	state balancer.SubConnState,
) {
	entry, ok := b.bySubConn[sc]
	if !ok {
		return
	}
	if entry.state == connectivity.TransientFailure &&
		(state.ConnectivityState == connectivity.Idle ||
			state.ConnectivityState == connectivity.Connecting) {
		if state.ConnectivityState == connectivity.Idle {
			sc.Connect()
		}
		return
	}
	entry.state = state.ConnectivityState
	entry.err = state.ConnectionError
	if state.ConnectivityState == connectivity.Idle {
		sc.Connect()
	}
	b.publishState()
}

func (b *weightedBalancer) publishState() {
	items := make([]*weightedItem, 0, b.subConns.Len())
	hasConnecting := false
	var lastErr error
	for _, value := range b.subConns.Values() {
		entry := value.(*weightedSubConn)
		switch entry.state {
		case connectivity.Ready:
			weight := etcd.GetWeightFromAddr(entry.addr)
			items = append(items, &weightedItem{
				sc:              entry.sc,
				weight:          weight,
				effectiveWeight: weight,
			})
		case connectivity.Idle, connectivity.Connecting:
			hasConnecting = true
		case connectivity.TransientFailure:
			if entry.err != nil {
				lastErr = entry.err
			}
		}
	}

	if len(items) > 0 {
		b.cc.UpdateState(balancer.State{
			ConnectivityState: connectivity.Ready,
			Picker:            &weightedPicker{items: items},
		})
		return
	}
	if hasConnecting {
		b.cc.UpdateState(balancer.State{
			ConnectivityState: connectivity.Connecting,
			Picker:            base.NewErrPicker(balancer.ErrNoSubConnAvailable),
		})
		return
	}
	if lastErr == nil {
		lastErr = b.resolverErr
	}
	if lastErr == nil {
		lastErr = balancer.ErrNoSubConnAvailable
	}
	b.cc.UpdateState(balancer.State{
		ConnectivityState: connectivity.TransientFailure,
		Picker:            base.NewErrPicker(lastErr),
	})
}

func (b *weightedBalancer) ResolverError(err error) {
	b.resolverErr = err
	b.publishState()
}

func (b *weightedBalancer) UpdateSubConnState(
	sc balancer.SubConn,
	state balancer.SubConnState,
) {
	b.updateSubConnState(sc, state)
}

func (b *weightedBalancer) Close() {
	for _, value := range b.subConns.Values() {
		value.(*weightedSubConn).sc.Shutdown()
	}
	b.subConns = grpcResolver.NewAddressMap()
	b.bySubConn = make(map[balancer.SubConn]*weightedSubConn)
}

func (b *weightedBalancer) ExitIdle() {
	for _, value := range b.subConns.Values() {
		entry := value.(*weightedSubConn)
		if entry.state == connectivity.Idle {
			entry.sc.Connect()
		}
	}
}

type weightedItem struct {
	sc              balancer.SubConn
	weight          int
	effectiveWeight int
	currentWeight   int
}

type weightedPicker struct {
	mu    sync.Mutex
	items []*weightedItem
}

func (p *weightedPicker) Pick(balancer.PickInfo) (balancer.PickResult, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if len(p.items) == 0 {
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

	return balancer.PickResult{SubConn: best.sc}, nil
}
