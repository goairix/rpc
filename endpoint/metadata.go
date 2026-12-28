package endpoint

import (
	"maps"
	"slices"

	grpcResolver "google.golang.org/grpc/resolver"
)

// Metadata 描述附加在 gRPC Resolver Endpoint 上的完整服务实例元数据，
// 供自定义负载均衡器或路由 Picker（如泳道、灰度和区域亲和路由）读取。
type Metadata struct {
	ID           string
	ServiceName  string
	Address      string
	Version      string
	Env          string
	Weight       int
	Status       string
	Tags         []string
	Properties   map[string]string
	RegisterTime int64
}

// Clone 返回 Metadata 的深拷贝，避免外部修改共享切片或 map。
func (m Metadata) Clone() Metadata {
	m.Tags = slices.Clone(m.Tags)
	m.Properties = maps.Clone(m.Properties)
	return m
}

type metadataAttributeKey struct{}

// endpointMetadataValue 包装含 slice/map 的 Metadata，
// 实现 gRPC attributes.Attributes.Equal 所需的 Equal(any) bool，
// 避免比较不可比较类型时触发 runtime panic。
type endpointMetadataValue struct {
	meta Metadata
}

func (v endpointMetadataValue) Equal(o any) bool {
	other, ok := o.(endpointMetadataValue)
	if !ok {
		return false
	}
	a, b := v.meta, other.meta
	return a.ID == b.ID &&
		a.ServiceName == b.ServiceName &&
		a.Address == b.Address &&
		a.Version == b.Version &&
		a.Env == b.Env &&
		a.Weight == b.Weight &&
		a.Status == b.Status &&
		a.RegisterTime == b.RegisterTime &&
		slices.Equal(a.Tags, b.Tags) &&
		maps.Equal(a.Properties, b.Properties)
}

// WithEndpointMetadata 返回携带服务实例元数据的端点副本（内部深拷贝保证属性不可变）。
func WithEndpointMetadata(ep grpcResolver.Endpoint, meta Metadata) grpcResolver.Endpoint {
	ep.Attributes = ep.Attributes.WithValue(
		metadataAttributeKey{},
		endpointMetadataValue{meta: meta.Clone()},
	)
	return ep
}

// GetMetadataFromEndpoint 从端点属性提取服务实例元数据副本。
func GetMetadataFromEndpoint(ep grpcResolver.Endpoint) (Metadata, bool) {
	v := ep.Attributes.Value(metadataAttributeKey{})
	if v == nil {
		return Metadata{}, false
	}
	wrapped, ok := v.(endpointMetadataValue)
	if !ok {
		return Metadata{}, false
	}
	return wrapped.meta.Clone(), true
}
