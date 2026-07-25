package etcd

import (
	"encoding/json"
	"testing"

	"github.com/dysodeng/rpc/metadata"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
)

func TestGetWeightFromAddr(t *testing.T) {
	tests := []struct {
		name string
		addr grpcResolver.Address
		want int
	}{
		{name: "missing attributes", addr: grpcResolver.Address{}, want: 100},
		{
			name: "wrong attribute type",
			addr: grpcResolver.Address{
				Attributes: attributes.New(weightAttributeKey{}, "invalid"),
			},
			want: 100,
		},
		{
			name: "zero weight",
			addr: grpcResolver.Address{
				Attributes: attributes.New(weightAttributeKey{}, WeightAddrInfo{}),
			},
			want: 100,
		},
		{
			name: "negative weight",
			addr: grpcResolver.Address{
				Attributes: attributes.New(
					weightAttributeKey{},
					WeightAddrInfo{Weight: -1},
				),
			},
			want: 100,
		},
		{
			name: "valid weight",
			addr: grpcResolver.Address{
				Attributes: attributes.New(
					weightAttributeKey{},
					WeightAddrInfo{Weight: 50},
				),
			},
			want: 50,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := GetWeightFromAddr(tt.addr); got != tt.want {
				t.Fatalf("GetWeightFromAddr() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestGetWeightFromEndpoint(t *testing.T) {
	endpoint := WithEndpointWeight(grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{{Addr: "127.0.0.1:9000"}},
	}, 50)
	if got := GetWeightFromEndpoint(endpoint); got != 50 {
		t.Fatalf("GetWeightFromEndpoint() = %d, want 50", got)
	}
	if got := GetWeightFromEndpoint(grpcResolver.Endpoint{}); got != 100 {
		t.Fatalf("default endpoint weight = %d, want 100", got)
	}
}

func TestGetWeightFromEndpointReadsLegacyAddressWeight(t *testing.T) {
	endpoint := grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{
			WithWeight(
				grpcResolver.Address{Addr: "127.0.0.1:9000"},
				50,
			),
		},
	}
	if got := GetWeightFromEndpoint(endpoint); got != 50 {
		t.Fatalf("legacy endpoint weight = %d, want 50", got)
	}
}

type recordingResolverClientConn struct {
	grpcResolver.ClientConn
	state grpcResolver.State
}

func (c *recordingResolverClientConn) UpdateState(state grpcResolver.State) error {
	c.state = state
	return nil
}

func TestHandleWatchEventFiltersStatusAndRestoresUpService(t *testing.T) {
	cc := &recordingResolverClientConn{}
	r := &resolver{cc: cc}
	meta := metadata.ServiceMetadata{
		ServiceName: "users",
		Address:     "127.0.0.1:9000",
		InstanceID:  "instance-1",
		Weight:      30,
		Status:      metadata.ServiceStatusDown,
	}

	r.handleWatchEvent(putEvent(t, meta))
	if _, ok := r.store.Load(meta.Address); ok {
		t.Fatal("down service remained in resolver store")
	}

	meta.Status = metadata.ServiceStatusUp
	r.handleWatchEvent(putEvent(t, meta))
	if _, ok := r.store.Load(meta.Address); !ok {
		t.Fatal("up service was not restored to resolver store")
	}
	if len(cc.state.Addresses) != 0 {
		t.Fatalf("legacy resolved addresses = %d, want 0", len(cc.state.Addresses))
	}
	if len(cc.state.Endpoints) != 1 {
		t.Fatalf("resolved endpoints = %d, want 1", len(cc.state.Endpoints))
	}
	if got := GetWeightFromEndpoint(cc.state.Endpoints[0]); got != 30 {
		t.Fatalf("resolved weight = %d, want 30", got)
	}
	if got := cc.state.Endpoints[0].Addresses[0].Addr; got != meta.Address {
		t.Fatalf("resolved address = %q, want %q", got, meta.Address)
	}
}

func putEvent(t *testing.T, meta metadata.ServiceMetadata) *clientv3.Event {
	t.Helper()
	value, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	return &clientv3.Event{
		Type: mvccpb.PUT,
		Kv:   &mvccpb.KeyValue{Value: value},
	}
}
