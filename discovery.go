package rpc

import (
	"errors"
	"fmt"
	"net/url"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/resolver"

	_ "github.com/goairix/rpc/balancer" // register weighted_round_robin balancer
	"github.com/goairix/rpc/breaker"
	"github.com/goairix/rpc/retry"
)

// ErrNilResolverBuilder is returned when ServiceDiscovery is used without a resolver.Builder.
var ErrNilResolverBuilder = errors.New("rpc: nil resolver builder")

// ErrNilTransportCredentials is returned when strict TLS credentials are required but nil is provided.
var ErrNilTransportCredentials = errors.New("rpc: nil transport credentials")

// ServiceDiscovery 服务发现
type ServiceDiscovery interface {
	// ServiceConn 获取服务连接信息
	ServiceConn(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error)
}

type serviceDiscovery struct {
	resolverBuilder resolver.Builder
}

func NewServiceDiscovery(resolverBuilder resolver.Builder) ServiceDiscovery {
	s := &serviceDiscovery{
		resolverBuilder: resolverBuilder,
	}
	return s
}

func (s *serviceDiscovery) ServiceConn(serviceName string, opts ...ServiceDiscoveryOption) (*grpc.ClientConn, error) {
	if s.resolverBuilder == nil {
		return nil, ErrNilResolverBuilder
	}
	if err := validateServiceName(serviceName); err != nil {
		return nil, err
	}

	options := &serviceDiscoveryOption{
		grpcDialOptions: []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())},
		lb:              RoundRobin,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}
	if options.optionErr != nil {
		return nil, options.optionErr
	}

	// 拦截器顺序：重试在外、熔断在内，确保每次真实尝试都被熔断准确统计，
	// 且熔断开启后返回 ErrCircuitOpen 可立即中止重试。
	var chain []grpc.UnaryClientInterceptor
	if options.withRetry { // 重试
		chain = append(chain, retry.Interceptor(options.retryPolicy))
	}
	if options.withBreaker && options.cb != nil { // 熔断器
		chain = append(chain, breaker.Interceptor(options.cb))
	}
	if len(chain) > 0 {
		options.grpcDialOptions = append(options.grpcDialOptions, grpc.WithChainUnaryInterceptor(chain...))
	}
	options.grpcDialOptions = append(
		options.grpcDialOptions,
		grpc.WithResolvers(s.resolverBuilder),
	)

	switch options.lb {
	case RoundRobin, PickFirst, WeightedRoundRobin:
		options.grpcDialOptions = append(
			options.grpcDialOptions,
			grpc.WithDefaultServiceConfig(fmt.Sprintf(`{"loadBalancingConfig":[{"%s":{}}]}`, options.lb)),
		)
	}

	// 发现名作为 URI 路径编码，保留名字中的 #、? 和 %。
	target := url.URL{Scheme: s.resolverBuilder.Scheme(), Path: "/" + serviceName}
	return grpc.NewClient(target.String(), options.grpcDialOptions...)
}

// ServiceDiscoveryLB 负载均衡
type ServiceDiscoveryLB string

const (
	PickFirst          ServiceDiscoveryLB = "pick_first"           // 选择第一个
	RoundRobin         ServiceDiscoveryLB = "round_robin"          // 轮询
	WeightedRoundRobin ServiceDiscoveryLB = "weighted_round_robin" // 加权轮询
)

type serviceDiscoveryOption struct {
	grpcDialOptions []grpc.DialOption
	lb              ServiceDiscoveryLB
	withBreaker     bool
	cb              breaker.CircuitBreaker
	withRetry       bool
	retryPolicy     *retry.Policy
	optionErr       error
}

type ServiceDiscoveryOption func(s *serviceDiscoveryOption)

// WithServiceDiscoveryLB 添加负载均衡选项
func WithServiceDiscoveryLB(lb ServiceDiscoveryLB) ServiceDiscoveryOption {
	return func(s *serviceDiscoveryOption) {
		s.lb = lb
	}
}

// WithServiceDiscoveryKeepalive 添加保活与超时选项
func WithServiceDiscoveryKeepalive(keepaliveTime, timeout time.Duration, backoffConf backoff.Config) ServiceDiscoveryOption {
	return func(s *serviceDiscoveryOption) {
		s.grpcDialOptions = append(
			s.grpcDialOptions,
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoffConf,
				MinConnectTimeout: timeout,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                keepaliveTime, // 保活时间
				Timeout:             timeout,       // 保活超时
				PermitWithoutStream: true,          // 没有活动流时也保持连接
			}),
		)
	}
}

// WithServiceDiscoveryGrpcDialTransportCredentials 设置连接凭据，nil 使用默认明文传输。
func WithServiceDiscoveryGrpcDialTransportCredentials(creds *credentials.TransportCredentials) ServiceDiscoveryOption {
	if creds == nil {
		return WithServiceDiscoveryGrpcDialOption(grpc.WithTransportCredentials(insecure.NewCredentials()))
	}
	return WithServiceDiscoveryGrpcDialOption(grpc.WithTransportCredentials(*creds))
}

// WithServiceDiscoveryTLS 严格设置客户端 TLS 传输凭据；传入 nil 时 ServiceConn 返回 ErrNilTransportCredentials，不会静默降级为明文。
func WithServiceDiscoveryTLS(creds credentials.TransportCredentials) ServiceDiscoveryOption {
	return func(s *serviceDiscoveryOption) {
		if creds == nil {
			s.optionErr = ErrNilTransportCredentials
			return
		}
		s.grpcDialOptions = append(s.grpcDialOptions, grpc.WithTransportCredentials(creds))
	}
}

func WithServiceDiscoveryGrpcDialOption(opts ...grpc.DialOption) ServiceDiscoveryOption {
	return func(s *serviceDiscoveryOption) {
		s.grpcDialOptions = append(s.grpcDialOptions, opts...)
	}
}

// WithServiceDiscoveryBreaker 设置熔断器
func WithServiceDiscoveryBreaker(cb breaker.CircuitBreaker) ServiceDiscoveryOption {
	return func(s *serviceDiscoveryOption) {
		s.withBreaker = true
		s.cb = cb
	}
}

// WithServiceDiscoveryRetry 设置重试
func WithServiceDiscoveryRetry(retryPolicy *retry.Policy) ServiceDiscoveryOption {
	return func(s *serviceDiscoveryOption) {
		s.withRetry = true
		s.retryPolicy = retryPolicy
	}
}
