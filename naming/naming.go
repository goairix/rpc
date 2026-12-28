package naming

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
)

// DefaultWeight 端点缺失或非正权重时使用的默认负载均衡权重。
const DefaultWeight = 100

// ErrInvalidServiceName 服务名非法（空串、含空白或路径分隔符、相对路径段）时返回。
var ErrInvalidServiceName = errors.New("naming: invalid service name")

// Status 服务实例运行状态。
type Status string

const (
	StatusUp       Status = "up"
	StatusDown     Status = "down"
	StatusStarting Status = "starting"
	StatusStopping Status = "stopping"
)

// Instance 描述一个已发布或已发现的 gRPC 服务实例。
// JSON 字段名保持与 etcd 控制面协议兼容。
type Instance struct {
	ID           string            `json:"instance_id"`
	ServiceName  string            `json:"service_name"`
	Address      string            `json:"address"`
	Version      string            `json:"version,omitempty"`
	Env          string            `json:"env,omitempty"`
	Weight       int               `json:"weight,omitempty"`
	Status       Status            `json:"status"`
	Tags         []string          `json:"tags,omitempty"`
	Metadata     map[string]string `json:"properties,omitempty"`
	RegisterTime int64             `json:"register_time,omitempty"`
}

// Clone 返回深拷贝实例，避免外部回调修改内部缓存。
func (i Instance) Clone() Instance {
	i.Tags = slices.Clone(i.Tags)
	i.Metadata = maps.Clone(i.Metadata)
	return i
}

const maxServiceNameLength = 255

// ValidateServiceName 校验逻辑服务名合法性：仅允许安全 ASCII 标识字符 [A-Za-z0-9._:-]，
// 禁止空串、超长、首尾点号及相对路径段，防范路径/查询/标签选择器注入。
func ValidateServiceName(serviceName string) error {
	if len(serviceName) == 0 || len(serviceName) > maxServiceNameLength ||
		serviceName[0] == '.' || serviceName[len(serviceName)-1] == '.' ||
		strings.Contains(serviceName, "..") {
		return fmt.Errorf("%w: %q", ErrInvalidServiceName, serviceName)
	}
	for i := 0; i < len(serviceName); i++ {
		c := serviceName[i]
		isAlphaNum := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
		if !isAlphaNum && c != '.' && c != '_' && c != '-' && c != ':' {
			return fmt.Errorf("%w: %q", ErrInvalidServiceName, serviceName)
		}
	}
	return nil
}

// InstanceFilter 判断实例是否应参与客户端负载均衡（返回 true 表示保留）。
type InstanceFilter func(Instance) bool

// FilterByEnv 仅保留匹配指定环境的实例；env 为空时放行全部实例。
func FilterByEnv(env string) InstanceFilter {
	return func(inst Instance) bool {
		return env == "" || inst.Env == env
	}
}

// FilterByVersion 仅保留匹配指定版本的实例；version 为空时放行全部实例。
func FilterByVersion(version string) InstanceFilter {
	return func(inst Instance) bool {
		return version == "" || inst.Version == version
	}
}

// FilterByTags 仅保留同时包含所有指定标签的实例。
func FilterByTags(required ...string) InstanceFilter {
	req := slices.Clone(required)
	return func(inst Instance) bool {
		for _, tag := range req {
			if !slices.Contains(inst.Tags, tag) {
				return false
			}
		}
		return true
	}
}

// RegisterOptions 单次服务注册的可选配置。
type RegisterOptions struct {
	// OnChange 当外部控制面变更该实例元数据时触发，接收深拷贝副本。
	OnChange func(Instance)
}

// RegisterOption 配置 RegisterOptions。
type RegisterOption func(*RegisterOptions)

// WithOnChange 注册外部元数据/状态变更回调。
func WithOnChange(fn func(Instance)) RegisterOption {
	return func(o *RegisterOptions) {
		o.OnChange = fn
	}
}

// Registration 表示单个服务实例的发布生命周期句柄。
type Registration interface {
	// Instance 返回当前最新的实例元数据副本。
	Instance() Instance
	// Update 更新已发布实例的可变元数据（如状态、权重、标签、属性）。
	Update(ctx context.Context, inst Instance) error
	// Deregister 停止续期与 watch 并从注册中心注销该实例（幂等）。
	Deregister(ctx context.Context) error
}

// Registrar 服务端服务注册抽象接口。
type Registrar interface {
	Register(ctx context.Context, inst Instance, opts ...RegisterOption) (Registration, error)
	Close() error
}

// Watcher 订阅单个服务的完整实例快照流。
// 约定：Discovery.Watch 内部必须原子获取初始快照（如 etcd Get(R)->Watch(R+1)、
// Consul 首次查询获取 WaitIndex、K8s List(RV)->Watch(RV)），并将其作为第一次 Next(ctx)
// 的返回值，从而彻底消除 Get 与 Watch 之间的事件丢失窗口。
type Watcher interface {
	Next(ctx context.Context) ([]Instance, error)
	Close() error
}

// Discovery 客户端服务发现抽象接口。
type Discovery interface {
	GetInstances(ctx context.Context, serviceName string) ([]Instance, error)
	Watch(ctx context.Context, serviceName string) (Watcher, error)
	Close() error
}
