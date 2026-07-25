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
				BalancerAttributes: attributes.New(weightAttributeKey{}, "invalid"),
			},
			want: 100,
		},
		{
			name: "zero weight",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(weightAttributeKey{}, WeightAddrInfo{}),
			},
			want: 100,
		},
		{
			name: "negative weight",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(
					weightAttributeKey{},
					WeightAddrInfo{Weight: -1},
				),
			},
			want: 100,
		},
		{
			name: "valid weight",
			addr: grpcResolver.Address{
				BalancerAttributes: attributes.New(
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
	if len(cc.state.Addresses) != 1 {
		t.Fatalf("resolved addresses = %d, want 1", len(cc.state.Addresses))
	}
	if got := GetWeightFromAddr(cc.state.Addresses[0]); got != 30 {
		t.Fatalf("resolved weight = %d, want 30", got)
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
