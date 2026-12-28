package endpoint

import (
	"testing"

	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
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
			name:     "zero weight",
			endpoint: WithEndpointWeight(grpcResolver.Endpoint{}, 0),
			want:     100,
		},
		{
			name:     "negative weight",
			endpoint: WithEndpointWeight(grpcResolver.Endpoint{}, -1),
			want:     100,
		},
		{
			name:     "valid weight",
			endpoint: WithEndpointWeight(grpcResolver.Endpoint{}, 50),
			want:     50,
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
