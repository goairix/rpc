package endpoint

import (
	"maps"
	"slices"

	"github.com/goairix/rpc/metadata"
	grpcResolver "google.golang.org/grpc/resolver"
)

// metadataAttributeKey is the key used to store full service metadata on an endpoint.
type metadataAttributeKey struct{}

// endpointMetadataValue 包装含 slice/map 的 metadata.ServiceMetadata，
// 实现 gRPC attributes.Attributes.Equal 所需的 Equal(any) bool，避免比较不可比较类型导致 panic。
type endpointMetadataValue struct {
	meta metadata.ServiceMetadata
}

func (v endpointMetadataValue) Equal(o any) bool {
	other, ok := o.(endpointMetadataValue)
	if !ok {
		return false
	}
	a, b := v.meta, other.meta
	return a.ServiceName == b.ServiceName &&
		a.Version == b.Version &&
		a.Address == b.Address &&
		a.Env == b.Env &&
		a.Weight == b.Weight &&
		a.Status == b.Status &&
		a.RegisterTime == b.RegisterTime &&
		a.InstanceID == b.InstanceID &&
		slices.Equal(a.Tags, b.Tags) &&
		maps.Equal(a.Properties, b.Properties)
}

func cloneServiceMetadata(meta metadata.ServiceMetadata) metadata.ServiceMetadata {
	if meta.Tags != nil {
		meta.Tags = append([]string(nil), meta.Tags...)
	}
	if meta.Properties != nil {
		meta.Properties = maps.Clone(meta.Properties)
	}
	return meta
}

// WithEndpointMetadata 返回携带服务元数据的端点副本（内部深拷贝以保证属性不可变）。
func WithEndpointMetadata(
	ep grpcResolver.Endpoint,
	meta metadata.ServiceMetadata,
) grpcResolver.Endpoint {
	ep.Attributes = ep.Attributes.WithValue(
		metadataAttributeKey{},
		endpointMetadataValue{meta: cloneServiceMetadata(meta)},
	)
	return ep
}

// GetMetadataFromEndpoint 从端点属性提取服务元数据副本。
func GetMetadataFromEndpoint(ep grpcResolver.Endpoint) (metadata.ServiceMetadata, bool) {
	v := ep.Attributes.Value(metadataAttributeKey{})
	if v == nil {
		return metadata.ServiceMetadata{}, false
	}
	wrapped, ok := v.(endpointMetadataValue)
	if !ok {
		return metadata.ServiceMetadata{}, false
	}
	return cloneServiceMetadata(wrapped.meta), true
}
