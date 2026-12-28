package endpoint

import (
	"maps"
	"slices"
	"testing"

	grpcResolver "google.golang.org/grpc/resolver"
)

func TestEndpointMetadataRoundTripAndImmutability(t *testing.T) {
	src := Metadata{
		ID:           "inst-1",
		ServiceName:  "orders.Svc",
		Address:      "10.0.1.1:9000",
		Version:      "v1.2.3",
		Env:          "prod",
		Weight:       80,
		Status:       "up",
		Tags:         []string{"canary", "az1"},
		Properties:   map[string]string{"lane": "blue", "zone": "cn-east-1a"},
		RegisterTime: 1700000000,
	}

	ep := WithEndpointMetadata(grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{{Addr: src.Address}},
	}, src)

	// 修改源 slice/map 不得污染端点属性
	src.Tags[0] = "mutated"
	src.Properties["lane"] = "red"

	got, ok := GetMetadataFromEndpoint(ep)
	if !ok {
		t.Fatal("GetMetadataFromEndpoint returned ok=false")
	}
	if got.ID != "inst-1" || got.ServiceName != "orders.Svc" || got.Version != "v1.2.3" || got.Env != "prod" || got.Weight != 80 {
		t.Fatalf("got = %+v", got)
	}
	if !slices.Equal(got.Tags, []string{"canary", "az1"}) {
		t.Fatalf("Tags = %v, want [canary az1]", got.Tags)
	}
	if !maps.Equal(got.Properties, map[string]string{"lane": "blue", "zone": "cn-east-1a"}) {
		t.Fatalf("Properties = %v", got.Properties)
	}

	// 修改返回值也不得污染端点属性
	got.Tags[0] = "tampered"
	got.Properties["zone"] = "tampered"
	again, ok := GetMetadataFromEndpoint(ep)
	if !ok || again.Tags[0] != "canary" || again.Properties["zone"] != "cn-east-1a" {
		t.Fatalf("endpoint metadata was mutated through returned copy: %+v", again)
	}
}

func TestEndpointMetadataAttributesEqualDoesNotPanic(t *testing.T) {
	baseMeta := Metadata{
		ID:          "inst-1",
		ServiceName: "orders.Svc",
		Address:     "10.0.1.1:9000",
		Weight:      100,
		Status:      "up",
		Tags:        []string{"canary"},
		Properties:  map[string]string{"lane": "green"},
	}

	ep1 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), baseMeta)
	ep2 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), baseMeta)
	if !ep1.Attributes.Equal(ep2.Attributes) {
		t.Fatal("expected identical endpoint attributes to be Equal")
	}

	diffMeta := baseMeta.Clone()
	diffMeta.Properties["lane"] = "blue"
	ep3 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), diffMeta)
	if ep1.Attributes.Equal(ep3.Attributes) {
		t.Fatal("expected different metadata attributes not to be Equal")
	}

	if _, ok := GetMetadataFromEndpoint(grpcResolver.Endpoint{}); ok {
		t.Fatal("expected empty endpoint to return ok=false")
	}
}
