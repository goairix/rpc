package balancer

import (
	"errors"
	"math"
	"testing"

	"github.com/goairix/rpc/endpoint"
	"github.com/goairix/rpc/naming/etcd"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/connectivity"
	grpcStats "google.golang.org/grpc/experimental/stats"
	grpcResolver "google.golang.org/grpc/resolver"
)

type fakeSubConn struct {
	balancer.SubConn
	addresses      []grpcResolver.Address
	connects       int
	shutdowns      int
	healthListener func(balancer.SubConnState)
}

func (s *fakeSubConn) Connect() {
	s.connects++
}

func (s *fakeSubConn) UpdateAddresses(addresses []grpcResolver.Address) {
	s.addresses = append([]grpcResolver.Address(nil), addresses...)
}

func (s *fakeSubConn) Shutdown() {
	s.shutdowns++
}

func (s *fakeSubConn) RegisterHealthListener(
	listener func(balancer.SubConnState),
) {
	s.healthListener = listener
}

type fixedPicker struct {
	sc balancer.SubConn
}

func (p fixedPicker) Pick(
	balancer.PickInfo,
) (balancer.PickResult, error) {
	return balancer.PickResult{SubConn: p.sc}, nil
}

func TestWeightedPickerDistributesOneFullCycle(t *testing.T) {
	a, b, c := &fakeSubConn{}, &fakeSubConn{}, &fakeSubConn{}
	picker := newWeightedPicker([]*weightedItem{
		{picker: fixedPicker{sc: a}, weight: 5},
		{picker: fixedPicker{sc: b}, weight: 3},
		{picker: fixedPicker{sc: c}, weight: 2},
	})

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

func TestWeightedPickerBoundsPrecomputedSchedule(t *testing.T) {
	picker := newWeightedPicker([]*weightedItem{
		{picker: fixedPicker{sc: &fakeSubConn{}}, weight: 1_000_000_007},
		{picker: fixedPicker{sc: &fakeSubConn{}}, weight: 1_000_000_009},
	})
	if got := len(picker.schedule); got > maxWeightedScheduleSize {
		t.Fatalf(
			"schedule length = %d, want at most %d",
			got,
			maxWeightedScheduleSize,
		)
	}
}

func TestWeightedPickerDoesNotDistortLargeWeightRatios(t *testing.T) {
	heavy, light := &fakeSubConn{}, &fakeSubConn{}
	picker := newWeightedPicker([]*weightedItem{
		{picker: fixedPicker{sc: heavy}, weight: 4096},
		{picker: fixedPicker{sc: light}, weight: 1},
	})

	const picks = 1_000_000
	lightPicks := 0
	for range picks {
		result, err := picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		if result.SubConn == light {
			lightPicks++
		}
	}
	if lightPicks < 100 || lightPicks > 500 {
		t.Fatalf(
			"light endpoint picked %d times out of %d; want ratio near 1:4096",
			lightPicks,
			picks,
		)
	}
}

func TestWeightedPickerHandlesTotalWeightOverflow(t *testing.T) {
	first, second, third := &fakeSubConn{}, &fakeSubConn{}, &fakeSubConn{}
	picker := newWeightedPicker([]*weightedItem{
		{picker: fixedPicker{sc: first}, weight: math.MaxInt},
		{picker: fixedPicker{sc: second}, weight: math.MaxInt - 1},
		{picker: fixedPicker{sc: third}, weight: math.MaxInt - 2},
	})

	for range 100 {
		result, err := picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		if result.SubConn != first &&
			result.SubConn != second &&
			result.SubConn != third {
			t.Fatalf("unexpected SubConn picked: %v", result.SubConn)
		}
	}
}

func BenchmarkWeightedPickerParallel(b *testing.B) {
	picker := newWeightedPicker([]*weightedItem{
		{
			picker: fixedPicker{sc: &fakeSubConn{}},
			weight: 5,
		},
		{
			picker: fixedPicker{sc: &fakeSubConn{}},
			weight: 3,
		},
		{
			picker: fixedPicker{sc: &fakeSubConn{}},
			weight: 2,
		},
	})
	info := balancer.PickInfo{}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := picker.Pick(info); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkWeightedPickerAliasParallel(b *testing.B) {
	picker := newWeightedPicker([]*weightedItem{
		{
			picker: fixedPicker{sc: &fakeSubConn{}},
			weight: 4096,
		},
		{
			picker: fixedPicker{sc: &fakeSubConn{}},
			weight: 1,
		},
	})
	info := balancer.PickInfo{}
	b.ReportAllocs()
	b.ResetTimer()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := picker.Pick(info); err != nil {
				b.Fatal(err)
			}
		}
	})
}

type fakeClientConn struct {
	balancer.ClientConn
	subConns  []*fakeSubConn
	addresses [][]grpcResolver.Address
	options   []balancer.NewSubConnOptions
	state     balancer.State
}

type noOpMetricsRecorder struct {
	grpcStats.UnimplementedMetricsRecorder
}

func (noOpMetricsRecorder) RecordInt64Count(
	*grpcStats.Int64CountHandle,
	int64,
	...string,
) {
}

func (noOpMetricsRecorder) RecordFloat64Count(
	*grpcStats.Float64CountHandle,
	float64,
	...string,
) {
}

func (noOpMetricsRecorder) RecordInt64Histo(
	*grpcStats.Int64HistoHandle,
	int64,
	...string,
) {
}

func (noOpMetricsRecorder) RecordFloat64Histo(
	*grpcStats.Float64HistoHandle,
	float64,
	...string,
) {
}

func (noOpMetricsRecorder) RecordInt64Gauge(
	*grpcStats.Int64GaugeHandle,
	int64,
	...string,
) {
}

func (*fakeClientConn) MetricsRecorder() grpcStats.MetricsRecorder {
	return noOpMetricsRecorder{}
}

func (c *fakeClientConn) NewSubConn(
	addresses []grpcResolver.Address,
	opts balancer.NewSubConnOptions,
) (balancer.SubConn, error) {
	sc := &fakeSubConn{
		addresses: append([]grpcResolver.Address(nil), addresses...),
	}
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

func setSubConnState(
	cc *fakeClientConn,
	index int,
	state balancer.SubConnState,
) {
	cc.options[index].StateListener(state)
	if state.ConnectivityState == connectivity.Ready {
		if listener := cc.subConns[index].healthListener; listener != nil {
			listener(state)
		}
	}
}

func subConnForAddress(
	t *testing.T,
	cc *fakeClientConn,
	address string,
) balancer.SubConn {
	t.Helper()
	for _, subConn := range cc.subConns {
		for _, candidate := range subConn.addresses {
			if candidate.Addr == address {
				return subConn
			}
		}
	}
	t.Fatalf("SubConn for address %q not found", address)
	return nil
}

func TestBalancerReadsLegacyAddressWeights(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	legacy := []grpcResolver.Address{
		etcd.WithWeight(grpcResolver.Address{Addr: "a"}, 3),
		etcd.WithWeight(grpcResolver.Address{Addr: "b"}, 1),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Addresses: legacy},
	}); err != nil {
		t.Fatal(err)
	}
	setSubConnState(cc, 0, balancer.SubConnState{
		ConnectivityState: connectivity.Ready,
	})
	setSubConnState(cc, 1, balancer.SubConnState{
		ConnectivityState: connectivity.Ready,
	})

	legacyCounts := map[balancer.SubConn]int{}
	for range 4 {
		pick, err := cc.state.Picker.Pick(balancer.PickInfo{})
		if err != nil {
			t.Fatal(err)
		}
		legacyCounts[pick.SubConn]++
	}
	if legacyCounts[subConnForAddress(t, cc, "a")] != 3 || legacyCounts[subConnForAddress(t, cc, "b")] != 1 {
		t.Fatalf("legacy picks = %v, want 3:1", legacyCounts)
	}
}

func TestBalancerRefreshesWeightWithoutRecreatingSubConn(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	initial := []grpcResolver.Endpoint{
		etcd.WithEndpointWeight(grpcResolver.Endpoint{Addresses: []grpcResolver.Address{{Addr: "a"}}}, 100),
		etcd.WithEndpointWeight(grpcResolver.Endpoint{Addresses: []grpcResolver.Address{{Addr: "b"}}}, 100),
	}
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{Endpoints: initial},
	}); err != nil {
		t.Fatal(err)
	}
	for i := range cc.subConns {
		setSubConnState(cc, i, balancer.SubConnState{ConnectivityState: connectivity.Ready})
	}

	updated := []grpcResolver.Endpoint{
		endpoint.WithEndpointWeight(grpcResolver.Endpoint{Addresses: []grpcResolver.Address{{Addr: "a"}}}, 10),
		endpoint.WithEndpointWeight(grpcResolver.Endpoint{Addresses: []grpcResolver.Address{{Addr: "b"}}}, 90),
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
	a := subConnForAddress(t, cc, "a")
	bSubConn := subConnForAddress(t, cc, "b")
	if counts[a] != 10 || counts[bSubConn] != 90 {
		t.Fatalf(
			"updated pick counts = A:%d B:%d; want A:10 B:90",
			counts[a],
			counts[bSubConn],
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
	if got := cc.addresses[1]; len(got) != 1 ||
		got[0].Addr != "b" {
		t.Fatalf("replacement SubConn addresses = %+v", got)
	}

	cc.options[1].StateListener(balancer.SubConnState{
		ConnectivityState: connectivity.TransientFailure,
		ConnectionError:   errors.New("b unavailable"),
	})
	if len(cc.subConns) != 3 {
		t.Fatalf("created %d SubConns after failover, want 3", len(cc.subConns))
	}
	if got := cc.addresses[2]; len(got) != 1 ||
		got[0].Addr != "a" ||
		got[0].ServerName != "new.example.com" {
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

type exitIdleRecordingBalancer struct {
	balancer.Balancer
	calls int
}

func (b *exitIdleRecordingBalancer) ExitIdle() {
	b.calls++
}

func TestBalancerForwardsExitIdleToChild(t *testing.T) {
	child := &exitIdleRecordingBalancer{}
	b := &weightedBalancer{child: child}

	b.ExitIdle()

	if child.calls != 1 {
		t.Fatalf("child ExitIdle calls = %d, want 1", child.calls)
	}
}

func TestBalancerKeepsTransientFailureUntilReady(t *testing.T) {
	cc := &fakeClientConn{}
	b := newBuilder().Build(cc, balancer.BuildOptions{})
	if err := b.UpdateClientConnState(balancer.ClientConnState{
		ResolverState: grpcResolver.State{
			Addresses: []grpcResolver.Address{{Addr: "a"}},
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

	setSubConnState(cc, 0, balancer.SubConnState{
		ConnectivityState: connectivity.Ready,
	})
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
