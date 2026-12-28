// Package endpoint 提供 gRPC 负载均衡使用的端点权重属性。
package endpoint

import (
	"google.golang.org/grpc/attributes"
	grpcResolver "google.golang.org/grpc/resolver"
)

type weightAttributeKey struct{}

// WeightInfo 保存端点的负载均衡权重。
type WeightInfo struct {
	Weight int
}

const defaultWeight = 100

// GetWeightFromEndpoint 读取端点的负载均衡权重；缺失或非正数时回退到默认权重 100。
func GetWeightFromEndpoint(ep grpcResolver.Endpoint) int {
	return getWeight(ep.Attributes)
}

func getWeight(attrs *attributes.Attributes) int {
	v := attrs.Value(weightAttributeKey{})
	if v == nil {
		return defaultWeight
	}
	wi, ok := v.(WeightInfo)
	if !ok || wi.Weight <= 0 {
		return defaultWeight
	}
	return wi.Weight
}

// WithEndpointWeight 返回携带指定负载均衡权重的端点副本。
func WithEndpointWeight(
	ep grpcResolver.Endpoint,
	weight int,
) grpcResolver.Endpoint {
	ep.Attributes = ep.Attributes.WithValue(
		weightAttributeKey{},
		WeightInfo{Weight: weight},
	)
	return ep
}
