package endpoint

import (
	"maps"
	"slices"
	"testing"

	"github.com/goairix/rpc/metadata"
	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
)

func TestEndpointMetadataRoundTripAndImmutability(t *testing.T) {
	input := metadata.ServiceMetadata{
		ServiceName:  "order.OrderService",
		Version:      "v2.1.0",
		Address:      "10.0.0.10:9000",
		Env:          "prod",
		Weight:       80,
		Tags:         []string{"canary", "grpc"},
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 1700000123,
		InstanceID:   "inst-1",
		Properties: map[string]string{
			"lane": "gray",
			"zone": "az-a",
		},
	}

	ep := grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{{Addr: input.Address}},
	}
	ep = WithEndpointWeight(ep, input.Weight)
	ep = WithEndpointMetadata(ep, input)

	// 修改原始输入不应影响已写入的 Endpoint 属性。
	input.Tags[0] = "mutated-tag"
	input.Properties["lane"] = "mutated-lane"

	got, ok := GetMetadataFromEndpoint(ep)
	if !ok {
		t.Fatal("GetMetadataFromEndpoint() ok = false, want true")
	}
	if got.ServiceName != "order.OrderService" ||
		got.Version != "v2.1.0" ||
		got.Address != "10.0.0.10:9000" ||
		got.Env != "prod" ||
		got.Weight != 80 ||
		got.Status != metadata.ServiceStatusUp ||
		got.RegisterTime != 1700000123 ||
		got.InstanceID != "inst-1" ||
		!slices.Equal(got.Tags, []string{"canary", "grpc"}) ||
		!maps.Equal(got.Properties, map[string]string{"lane": "gray", "zone": "az-a"}) {
		t.Fatalf("GetMetadataFromEndpoint() = %+v", got)
	}
	if w := GetWeightFromEndpoint(ep); w != 80 {
		t.Fatalf("GetWeightFromEndpoint() = %d, want 80", w)
	}

	// 修改返回值也不应污染 Endpoint 属性。
	got.Tags[0] = "caller-mutated"
	got.Properties["zone"] = "caller-mutated"
	gotAgain, ok := GetMetadataFromEndpoint(ep)
	if !ok {
		t.Fatal("second GetMetadataFromEndpoint() ok = false, want true")
	}
	if gotAgain.Tags[0] != "canary" || gotAgain.Properties["zone"] != "az-a" {
		t.Fatalf("endpoint metadata was mutated through returned copy: %+v", gotAgain)
	}
}

func TestGetMetadataFromEndpointMissingOrWrongType(t *testing.T) {
	if _, ok := GetMetadataFromEndpoint(grpcResolver.Endpoint{}); ok {
		t.Fatal("missing metadata returned ok = true")
	}
	wrong := grpcResolver.Endpoint{
		Attributes: attributes.New(metadataAttributeKey{}, "invalid"),
	}
	if _, ok := GetMetadataFromEndpoint(wrong); ok {
		t.Fatal("wrong attribute type returned ok = true")
	}
}

func TestEndpointMetadataAttributesEqualDoesNotPanic(t *testing.T) {
	base := metadata.ServiceMetadata{
		ServiceName:  "users",
		Version:      "v1.0.0",
		Address:      "10.0.0.1:9000",
		Env:          "prod",
		Weight:       100,
		Tags:         []string{"a", "b"},
		Status:       metadata.ServiceStatusUp,
		RegisterTime: 100,
		InstanceID:   "id-1",
		Properties:   map[string]string{"lane": "base"},
	}

	ep1 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), base)
	ep2 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), base)
	if !ep1.Attributes.Equal(ep2.Attributes) {
		t.Fatal("equal metadata attributes reported not equal")
	}

	diffProps := base
	diffProps.Properties = map[string]string{"lane": "canary"}
	ep3 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), diffProps)
	if ep1.Attributes.Equal(ep3.Attributes) {
		t.Fatal("different properties reported equal")
	}

	diffTags := base
	diffTags.Tags = []string{"a"}
	ep4 := WithEndpointMetadata(WithEndpointWeight(grpcResolver.Endpoint{}, 100), diffTags)
	if ep1.Attributes.Equal(ep4.Attributes) {
		t.Fatal("different tags reported equal")
	}

	nilEmpty1 := WithEndpointMetadata(grpcResolver.Endpoint{}, metadata.ServiceMetadata{ServiceName: "s"})
	nilEmpty2 := WithEndpointMetadata(grpcResolver.Endpoint{}, metadata.ServiceMetadata{
		ServiceName: "s",
		Tags:        []string{},
		Properties:  map[string]string{},
	})
	if !nilEmpty1.Attributes.Equal(nilEmpty2.Attributes) {
		t.Fatal("nil and empty slices/maps should be considered equal")
	}
}
