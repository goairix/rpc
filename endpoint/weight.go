// Package endpoint 提供 gRPC 负载均衡使用的端点权重。
package endpoint

import (
	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
)

// weightAttributeKey is the key used to store load-balancing weight.
type weightAttributeKey struct{}

// WeightAddrInfo holds the weight information for a resolver address.
type WeightAddrInfo struct {
	Weight int
}

const defaultWeight = 100

// GetWeightFromAddr extracts the weight from a legacy resolver address.
// Deprecated: use GetWeightFromEndpoint.
func GetWeightFromAddr(addr grpcResolver.Address) int {
	return getWeight(addr.Attributes)
}

// GetWeightFromEndpoint extracts the load-balancing weight from an endpoint.
func GetWeightFromEndpoint(endpoint grpcResolver.Endpoint) int {
	if endpoint.Attributes.Value(weightAttributeKey{}) == nil &&
		len(endpoint.Addresses) == 1 {
		return getWeight(endpoint.Addresses[0].Attributes)
	}
	return getWeight(endpoint.Attributes)
}

func getWeight(attrs *attributes.Attributes) int {
	v := attrs.Value(weightAttributeKey{})
	if v == nil {
		return defaultWeight
	}
	wi, ok := v.(WeightAddrInfo)
	if !ok {
		return defaultWeight
	}
	if wi.Weight <= 0 {
		return defaultWeight
	}
	return wi.Weight
}

// WithWeight returns a legacy address carrying the supplied weight.
// Deprecated: use WithEndpointWeight.
func WithWeight(addr grpcResolver.Address, weight int) grpcResolver.Address {
	addr.Attributes = addr.Attributes.WithValue(
		weightAttributeKey{},
		WeightAddrInfo{Weight: weight},
	)
	return addr
}

// WithEndpointWeight returns an endpoint carrying the supplied weight.
func WithEndpointWeight(
	endpoint grpcResolver.Endpoint,
	weight int,
) grpcResolver.Endpoint {
	endpoint.Attributes = endpoint.Attributes.WithValue(
		weightAttributeKey{},
		WeightAddrInfo{Weight: weight},
	)
	return endpoint
}
