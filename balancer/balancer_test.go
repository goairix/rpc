package balancer

import (
	"testing"

	"github.com/dysodeng/rpc/naming/etcd"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	grpcResolver "google.golang.org/grpc/resolver"
)

type fakeSubConn struct {
	balancer.SubConn
	connects  int
	shutdowns int
}

func (s *fakeSubConn) Connect() {
	s.connects++
}

func (s *fakeSubConn) Shutdown() {
	s.shutdowns++
}

func TestWeightedPickerDistributesOneFullCycle(t *testing.T) {
	a, b, c := &fakeSubConn{}, &fakeSubConn{}, &fakeSubConn{}
	picker := &weightedPicker{items: []*weightedItem{
		{sc: a, weight: 5, effectiveWeight: 5},
		{sc: b, weight: 3, effectiveWeight: 3},
		{sc: c, weight: 2, effectiveWeight: 2},
	}}

	counts := map[balancer.SubConn]int{}
	for range 10 {
		result, err := picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		counts[result.SubConn]++
	}
	if counts[a] != 5 || counts[b] != 3 || counts[c] != 2 {
		t.Fatalf("pick counts = A:%d B:%d C:%d", counts[a], counts[b], counts[c])
	}
}

type fakeClientConn struct {
	balancer.ClientConn
	subConns []*fakeSubConn
	options  []balancer.NewSubConnOptions
	state    balancer.State
}

func (c *fakeClientConn) NewSubConn(
	_ []grpcResolver.Address,
	opts balancer.NewSubConnOptions,
) (balancer.SubConn, error) {
	sc := &fakeSubConn{}
	c.subConns = append(c.subConns, sc)
	c.options = append(c.options, opts)
	return sc, nil
}

func (c *fakeClientConn) UpdateState(state balancer.State) {
	c.state = state
}

func TestBalancerRefreshesWeightWithoutRecreatingSubConn(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	initial := []grpcResolver.Address{
		weightedAddress("a", 100),
		weightedAddress("b", 100),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Addresses: initial},
	}); err != nil {
		t.Fatal(err)
	}
	cc.options[0].StateListener(balancer.SubConnState{ConnectivityState: connectivity.Ready})
	cc.options[1].StateListener(balancer.SubConnState{ConnectivityState: connectivity.Ready})

	updated := []grpcResolver.Address{
		weightedAddress("a", 10),
		weightedAddress("b", 90),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Addresses: updated},
	}); err != nil {
		t.Fatal(err)
	}
	if len(cc.subConns) != 2 {
		t.Fatalf("created %d SubConns, want 2", len(cc.subConns))
	}

	counts := map[balancer.SubConn]int{}
	for range 100 {
		result, err := cc.state.Picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		counts[result.SubConn]++
	}
	if counts[cc.subConns[0]] != 10 || counts[cc.subConns[1]] != 90 {
		t.Fatalf(
			"updated pick counts = A:%d B:%d; want A:10 B:90",
			counts[cc.subConns[0]],
			counts[cc.subConns[1]],
		)
	}
}

func weightedAddress(address string, weight int) grpcResolver.Address {
	return etcd.WithWeight(grpcResolver.Address{Addr: address}, weight)
}
