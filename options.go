package rpc

import (
	"errors"

	"github.com/goairix/rpc/naming"
)

// LoadBalancer 客户端负载均衡策略名称。
type LoadBalancer string

const (
	PickFirst          LoadBalancer = "pick_first"           // 选择第一个可用端点
	RoundRobin         LoadBalancer = "round_robin"          // 轮询
	WeightedRoundRobin LoadBalancer = "weighted_round_robin" // 平滑加权轮询
)

var (
	// ErrClientClosed 当向已关闭的 Client 请求连接时返回。
	ErrClientClosed = errors.New("rpc: client is closed")
	// ErrNoDiscovery 当调用 Client.Conn 但未配置任何 Discovery 或 ResolverBuilder 时返回。
	ErrNoDiscovery = errors.New("rpc: discovery or resolver builder is not configured")
	// ErrNoTransportSecurity 当 NewClient 未显式配置 WithTLS 或 WithInsecure 时返回。
	ErrNoTransportSecurity = errors.New("rpc: transport security not set (use WithTLS or WithInsecure)")
	// ErrNilTransportCredentials 当 WithTLS 传入 nil 凭据时返回。
	ErrNilTransportCredentials = errors.New("rpc: nil transport credentials")
	// ErrInvalidServiceName 服务名非法时返回。
	ErrInvalidServiceName = naming.ErrInvalidServiceName
)
