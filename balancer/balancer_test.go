package balancer

import (
	"errors"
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
	subConns  []*fakeSubConn
	addresses [][]grpcResolver.Address
	options   []balancer.NewSubConnOptions
	state     balancer.State
}

func (c *fakeClientConn) NewSubConn(
	addresses []grpcResolver.Address,
	opts balancer.NewSubConnOptions,
) (balancer.SubConn, error) {
	sc := &fakeSubConn{}
	c.subConns = append(c.subConns, sc)
	c.addresses = append(
		c.addresses,
		append([]grpcResolver.Address(nil), addresses...),
	)
	c.options = append(c.options, opts)
	return sc, nil
}

func (c *fakeClientConn) UpdateState(state balancer.State) {
	c.state = state
}

func TestBalancerRefreshesWeightWithoutRecreatingSubConn(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	initial := []grpcResolver.Endpoint{
		weightedEndpoint("a", 100),
		weightedEndpoint("b", 100),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Endpoints: initial},
	}); err != nil {
		t.Fatal(err)
	}
	cc.options[0].StateListener(balancer.SubConnState{ConnectivityState: connectivity.Ready})
	cc.options[1].StateListener(balancer.SubConnState{ConnectivityState: connectivity.Ready})

	updated := []grpcResolver.Endpoint{
		weightedEndpoint("a", 10),
		weightedEndpoint("b", 90),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Endpoints: updated},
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

func TestBalancerRecreatesSubConnWhenEndpointAddressesChange(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	initial := etcd.WithEndpointWeight(grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{
			{Addr: "a", ServerName: "old.example.com"},
			{Addr: "b"},
		},
	}, 100)
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{
			Endpoints: []grpcResolver.Endpoint{initial},
		},
	}); err != nil {
		t.Fatal(err)
	}

	updated := etcd.WithEndpointWeight(grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{
			{Addr: "b"},
			{Addr: "a", ServerName: "new.example.com"},
		},
	}, 100)
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{
			Endpoints: []grpcResolver.Endpoint{updated},
		},
	}); err != nil {
		t.Fatal(err)
	}

	if len(cc.subConns) != 2 {
		t.Fatalf("created %d SubConns, want 2", len(cc.subConns))
	}
	if cc.subConns[0].shutdowns != 1 {
		t.Fatalf(
			"old SubConn shutdown calls = %d, want 1",
			cc.subConns[0].shutdowns,
		)
	}
	if got := cc.addresses[1]; len(got) != 2 ||
		got[0].Addr != "b" ||
		got[1].ServerName != "new.example.com" {
		t.Fatalf("new SubConn addresses = %+v", got)
	}
}

func TestNormalizeResolverEndpointsKeepsExplicitEmptyEndpoints(t *testing.T) {
	endpoints := normalizeResolverEndpoints(grpcResolver.State{
		Addresses: []grpcResolver.Address{{Addr: "legacy"}},
		Endpoints: []grpcResolver.Endpoint{},
	})
	if endpoints == nil {
		t.Fatal("normalized endpoints = nil, want explicit empty slice")
	}
	if len(endpoints) != 0 {
		t.Fatalf("normalized endpoints = %d, want 0", len(endpoints))
	}
}

func TestBalancerKeepsTransientFailureUntilReady(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{
			Addresses: []grpcResolver.Address{weightedAddress("a", 100)},
		},
	}); err != nil {
		t.Fatal(err)
	}

	connectionErr := errors.New("dial failed")
	listener := cc.options[0].StateListener
	listener(balancer.SubConnState{
		ConnectivityState: connectivity.TransientFailure,
		ConnectionError:   connectionErr,
	})
	if cc.state.ConnectivityState != connectivity.TransientFailure {
		t.Fatalf("state = %s, want TRANSIENT_FAILURE", cc.state.ConnectivityState)
	}
	if _, err := cc.state.Picker.Pick(balancer.PickInfo{}); !errors.Is(err, connectionErr) {
		t.Fatalf("picker error = %v, want %v", err, connectionErr)
	}

	listener(balancer.SubConnState{ConnectivityState: connectivity.Idle})
	if cc.subConns[0].connects != 2 {
		t.Fatalf("Connect calls = %d, want 2", cc.subConns[0].connects)
	}
	if cc.state.ConnectivityState != connectivity.TransientFailure {
		t.Fatalf(
			"state after idle = %s, want TRANSIENT_FAILURE",
			cc.state.ConnectivityState,
		)
	}
	if _, err := cc.state.Picker.Pick(balancer.PickInfo{}); !errors.Is(err, connectionErr) {
		t.Fatalf("picker error after idle = %v, want %v", err, connectionErr)
	}

	listener(balancer.SubConnState{ConnectivityState: connectivity.Connecting})
	if cc.state.ConnectivityState != connectivity.TransientFailure {
		t.Fatalf(
			"state after connecting = %s, want TRANSIENT_FAILURE",
			cc.state.ConnectivityState,
		)
	}

	listener(balancer.SubConnState{ConnectivityState: connectivity.Ready})
	if cc.state.ConnectivityState != connectivity.Ready {
		t.Fatalf("state after ready = %s, want READY", cc.state.ConnectivityState)
	}
	result, err := cc.state.Picker.Pick(balancer.PickInfo{})
	if err != nil {
		t.Fatal(err)
	}
	if result.SubConn != cc.subConns[0] {
		t.Fatal("picker did not return the recovered SubConn")
	}
}

func weightedAddress(address string, weight int) grpcResolver.Address {
	return etcd.WithWeight(grpcResolver.Address{Addr: address}, weight)
}

func weightedEndpoint(address string, weight int) grpcResolver.Endpoint {
	return etcd.WithEndpointWeight(grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{{Addr: address}},
	}, weight)
}
