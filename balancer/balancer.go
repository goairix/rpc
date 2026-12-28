package balancer

import (
	"math/rand/v2"
	"sync/atomic"

	"github.com/goairix/rpc/endpoint"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/balancer/endpointsharding"
	"google.golang.org/grpc/balancer/pickfirst"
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
		balancer.Get(pickfirst.Name).Build,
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
		ResolverState: pickfirst.EnableHealthListener(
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
		ep := grpcResolver.Endpoint{
			Addresses: []grpcResolver.Address{addr},
		}
		ep = endpoint.WithEndpointWeight(
			ep,
			endpoint.GetWeightFromEndpoint(ep),
		)
		endpoints = append(endpoints, ep)
	}
	return endpoints
}

func (b *weightedBalancer) UpdateState(state balancer.State) {
	childStates := endpointsharding.ChildStatesFromPicker(state.Picker)
	items := make([]*weightedItem, 0, len(childStates))
	for _, child := range childStates {
		if child.State.ConnectivityState == connectivity.Ready &&
			child.State.Picker != nil {
			weight := endpoint.GetWeightFromEndpoint(child.Endpoint)
			items = append(items, &weightedItem{
				picker: child.State.Picker,
				weight: weight,
			})
		}
	}

	if len(items) > 0 {
		b.ClientConn.UpdateState(balancer.State{
			ConnectivityState: connectivity.Ready,
			Picker:            newWeightedPicker(items),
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

func (b *weightedBalancer) ExitIdle() {
	b.child.ExitIdle()
}

type weightedItem struct {
	picker balancer.Picker
	weight int
}

type weightedPicker struct {
	next               atomic.Uint64
	_                  [56]byte // 避免多核原子递增与只读切片字段共享缓存行（false sharing）
	schedule           []balancer.Picker
	aliasPickers       []balancer.Picker
	aliasAlternatives  []balancer.Picker
	aliasProbabilities []float64
}

const (
	maxWeightedScheduleSize = 4096
	maxWeightedScheduleWork = 65536
)

func newWeightedPicker(items []*weightedItem) *weightedPicker {
	pickers := make([]balancer.Picker, 0, len(items))
	weights := make([]uint64, 0, len(items))
	var commonDivisor uint64
	for _, item := range items {
		if item == nil || item.picker == nil || item.weight <= 0 {
			continue
		}
		weight := uint64(item.weight)
		pickers = append(pickers, item.picker)
		weights = append(weights, weight)
		if commonDivisor == 0 {
			commonDivisor = weight
		} else {
			commonDivisor = greatestCommonDivisor(commonDivisor, weight)
		}
	}

	if commonDivisor == 0 {
		return &weightedPicker{}
	}

	var totalWeight uint64
	totalWeightOverflow := false
	for index, weight := range weights {
		weights[index] = weight / commonDivisor
		if ^uint64(0)-totalWeight < weights[index] {
			totalWeightOverflow = true
		} else {
			totalWeight += weights[index]
		}
	}

	// 所有节点归一化权重相等时，O(N) 直接复用 pickers 切片，避免 O(N^2) 平滑调度表构建。
	if !totalWeightOverflow && totalWeight == uint64(len(pickers)) {
		return &weightedPicker{schedule: pickers}
	}

	if totalWeightOverflow || totalWeight > maxWeightedScheduleSize ||
		totalWeight*uint64(len(pickers)) > maxWeightedScheduleWork {
		return newAliasWeightedPicker(pickers, weights)
	}

	currentWeights := make([]int64, len(pickers))
	schedule := make([]balancer.Picker, 0, int(totalWeight))
	for range totalWeight {
		bestIndex := -1
		for index, weight := range weights {
			currentWeights[index] += int64(weight)
			if bestIndex == -1 ||
				currentWeights[index] > currentWeights[bestIndex] {
				bestIndex = index
			}
		}
		currentWeights[bestIndex] -= int64(totalWeight)
		schedule = append(schedule, pickers[bestIndex])
	}
	return &weightedPicker{schedule: schedule}
}

func newAliasWeightedPicker(
	pickers []balancer.Picker,
	weights []uint64,
) *weightedPicker {
	count := len(pickers)
	probabilities := make([]float64, count)
	alternatives := append([]balancer.Picker(nil), pickers...)
	if count == 1 {
		probabilities[0] = 1
		return &weightedPicker{
			aliasPickers:       pickers,
			aliasAlternatives:  alternatives,
			aliasProbabilities: probabilities,
		}
	}

	var maxWeight uint64
	for _, weight := range weights {
		if weight > maxWeight {
			maxWeight = weight
		}
	}
	scaledTotal := 0.0
	for _, weight := range weights {
		scaledTotal += float64(weight) / float64(maxWeight)
	}

	small := make([]int, 0, count)
	large := make([]int, 0, count)
	scaled := make([]float64, count)
	for index, weight := range weights {
		scaled[index] = float64(weight) / float64(maxWeight) *
			float64(count) / scaledTotal
		if scaled[index] < 1 {
			small = append(small, index)
		} else {
			large = append(large, index)
		}
	}

	for len(small) > 0 && len(large) > 0 {
		smallIndex := small[len(small)-1]
		small = small[:len(small)-1]
		largeIndex := large[len(large)-1]
		large = large[:len(large)-1]

		probabilities[smallIndex] = scaled[smallIndex]
		alternatives[smallIndex] = pickers[largeIndex]
		scaled[largeIndex] = scaled[largeIndex] + scaled[smallIndex] - 1
		if scaled[largeIndex] < 1 {
			small = append(small, largeIndex)
		} else {
			large = append(large, largeIndex)
		}
	}
	for _, index := range small {
		probabilities[index] = 1
	}
	for _, index := range large {
		probabilities[index] = 1
	}

	return &weightedPicker{
		aliasPickers:       pickers,
		aliasAlternatives:  alternatives,
		aliasProbabilities: probabilities,
	}
}

func greatestCommonDivisor(a, b uint64) uint64 {
	for b != 0 {
		a, b = b, a%b
	}
	return a
}

func (p *weightedPicker) Pick(
	info balancer.PickInfo,
) (balancer.PickResult, error) {
	if len(p.schedule) == 0 {
		if len(p.aliasPickers) == 0 {
			return balancer.PickResult{}, balancer.ErrNoSubConnAvailable
		}
		// alias 路径使用每 P 无锁 PRNG，彻底避免多核全局原子计数器争用。
		random := rand.Uint64()
		index := int(random % uint64(len(p.aliasPickers)))
		probabilitySample := float64(rand.Uint64()>>11) * (1.0 / (1 << 53))
		picker := p.aliasPickers[index]
		if probabilitySample >= p.aliasProbabilities[index] {
			picker = p.aliasAlternatives[index]
		}
		return picker.Pick(info)
	}
	index := p.next.Add(1) - 1
	picker := p.schedule[index%uint64(len(p.schedule))]
	return picker.Pick(info)
}
