package balancer

import (
	"sync"

	"github.com/dysodeng/rpc/naming/etcd"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/base"
)

const Name = "weighted_round_robin"

func init() {
	balancer.Register(base.NewBalancerBuilder(Name, &weightedPickerBuilder{}, base.Config{HealthCheck: true}))
}

type weightedPickerBuilder struct{}

func (wpb *weightedPickerBuilder) Build(info base.PickerBuildInfo) balancer.Picker {
	if len(info.ReadySCs) == 0 {
		return base.NewErrPicker(balancer.ErrNoSubConnAvailable)
	}

	var items []*weightedItem
	for sc, scInfo := range info.ReadySCs {
		weight := etcd.GetWeightFromAddr(scInfo.Address)
		items = append(items, &weightedItem{
			sc:              sc,
			weight:          weight,
			effectiveWeight: weight,
			currentWeight:   0,
		})
	}

	return &weightedPicker{items: items}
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
