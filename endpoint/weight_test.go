package endpoint

import (
	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
	"testing"
)

func TestGetWeightFromEndpoint(t *testing.T) {
	tests := []struct {
		name     string
		endpoint grpcResolver.Endpoint
		want     int
	}{
		{
			name:     "missing attributes",
			endpoint: grpcResolver.Endpoint{},
			want:     100,
		},
		{
			name: "wrong attribute type",
			endpoint: grpcResolver.Endpoint{
				Attributes: attributes.New(weightAttributeKey{}, "invalid"),
			},
			want: 100,
		},
		{
			name: "zero weight",
			endpoint: grpcResolver.Endpoint{
				Attributes: attributes.New(weightAttributeKey{}, WeightAddrInfo{}),
			},
			want: 100,
		},
		{
			name: "negative weight",
			endpoint: grpcResolver.Endpoint{
				Attributes: attributes.New(
					weightAttributeKey{},
					WeightAddrInfo{Weight: -1},
				),
			},
			want: 100,
		},
		{
			name: "valid weight",
			endpoint: grpcResolver.Endpoint{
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
			if got := GetWeightFromEndpoint(tt.endpoint); got != tt.want {
				t.Fatalf("GetWeightFromEndpoint() = %d, want %d", got, tt.want)
			}
		})
	}
}

func TestGetWeightFromEndpointReadsLegacyAddressWeight(t *testing.T) {
	endpoint := grpcResolver.Endpoint{
		Addresses: []grpcResolver.Address{{
			Addr: "127.0.0.1:9000",
			Attributes: attributes.New(
				weightAttributeKey{},
				WeightAddrInfo{Weight: 50},
			),
		}},
	}
	if got := GetWeightFromEndpoint(endpoint); got != 50 {
		t.Fatalf("legacy endpoint weight = %d, want 50", got)
	}
}
