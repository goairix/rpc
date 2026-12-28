package rpc

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	grpcResolver "google.golang.org/grpc/resolver"

	_ "github.com/goairix/rpc/balancer" // register weighted_round_robin balancer
	"github.com/goairix/rpc/breaker"
	"github.com/goairix/rpc/metrics"
	"github.com/goairix/rpc/middleware"
	"github.com/goairix/rpc/naming"
	"github.com/goairix/rpc/retry"
)

var errDialSuperseded = errors.New("rpc: in-flight dial superseded by Remove")

// Client 统一 gRPC 客户端管理器，内置连接池、单飞建连、Shutdown 自愈、
// 服务发现/DNS/直连支持与按服务隔离的熔断重试治理。
type Client interface {
	// Conn 通过服务发现获取并复用目标服务的 *grpc.ClientConn。
	Conn(serviceName string, opts ...DialOption) (*grpc.ClientConn, error)
	// DialAddress 直接连接固定地址或标准 gRPC target（如 "127.0.0.1:9000"、"dns:///svc.ns.svc.cluster.local:9000"）。
	DialAddress(target string, opts ...DialOption) (*grpc.ClientConn, error)
	// Remove 淘汰并关闭指定 key（服务名或目标地址）对应的缓存连接。
	Remove(key string) error
	// Close 关闭所有缓存连接，之后调用 Conn/DialAddress 返回 ErrClientClosed。
	Close() error
}

type dialCall struct {
	done chan struct{}
	conn *grpc.ClientConn
	err  error
}

type client struct {
	resolverBuilder grpcResolver.Builder
	defaultOpts     clientConfig

	mu         sync.RWMutex
	conns      map[string]*grpc.ClientConn
	inFlight   map[string]*dialCall
	removedGen map[string]uint64
	closed     bool
	closeOnce  sync.Once
	closeErr   error
}

// NewClient 创建统一 gRPC 客户端。必须显式传入 WithTLS 或 WithInsecure，否则返回 ErrNoTransportSecurity。
func NewClient(opts ...ClientOption) (Client, error) {
	cfg := clientConfig{
		lb: RoundRobin,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.optionErr != nil {
		return nil, cfg.optionErr
	}
	if !cfg.transportSet {
		return nil, ErrNoTransportSecurity
	}

	rb := cfg.resolverBuilder
	if rb == nil && cfg.discovery != nil {
		var err error
		rb, err = naming.NewResolverBuilder(cfg.discovery, cfg.resolverOpts...)
		if err != nil {
			return nil, err
		}
	}

	return &client{
		resolverBuilder: rb,
		defaultOpts:     cfg,
		conns:           make(map[string]*grpc.ClientConn),
		inFlight:        make(map[string]*dialCall),
		removedGen:      make(map[string]uint64),
	}, nil
}

func isConnUsable(conn *grpc.ClientConn) bool {
	return conn != nil && conn.GetState() != connectivity.Shutdown
}

func (c *client) Conn(serviceName string, opts ...DialOption) (*grpc.ClientConn, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	if c.resolverBuilder == nil {
		return nil, ErrNoDiscovery
	}
	target := (&url.URL{Scheme: c.resolverBuilder.Scheme(), Path: "/" + serviceName}).String()
	return c.getOrDial(serviceName, target, true, opts...)
}

func (c *client) DialAddress(target string, opts ...DialOption) (*grpc.ClientConn, error) {
	trimmed := strings.TrimSpace(target)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty target address", ErrInvalidServiceName)
	}
	normalized := trimmed
	if !strings.Contains(trimmed, "://") {
		normalized = (&url.URL{Scheme: "passthrough", Path: "/" + trimmed}).String()
	}
	return c.getOrDial("addr:"+trimmed, normalized, false, opts...)
}

func (c *client) getOrDial(cacheKey, target string, useResolver bool, opts ...DialOption) (*grpc.ClientConn, error) {
	for {
		c.mu.RLock()
		if c.closed {
			c.mu.RUnlock()
			return nil, ErrClientClosed
		}
		if conn, ok := c.conns[cacheKey]; ok && isConnUsable(conn) {
			c.mu.RUnlock()
			return conn, nil
		}
		c.mu.RUnlock()

		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return nil, ErrClientClosed
		}
		if conn, ok := c.conns[cacheKey]; ok {
			if isConnUsable(conn) {
				c.mu.Unlock()
				return conn, nil
			}
			delete(c.conns, cacheKey)
		}
		if call, ok := c.inFlight[cacheKey]; ok {
			c.mu.Unlock()
			<-call.done
			if errors.Is(call.err, errDialSuperseded) {
				continue
			}
			return call.conn, call.err
		}
		callGen := c.removedGen[cacheKey]
		call := &dialCall{done: make(chan struct{})}
		c.inFlight[cacheKey] = call
		c.mu.Unlock()

		conn, err := c.dialOnce(cacheKey, target, useResolver, call, callGen, opts...)
		if errors.Is(err, errDialSuperseded) {
			continue
		}
		return conn, err
	}
}

func (c *client) dialOnce(
	cacheKey, target string,
	useResolver bool,
	call *dialCall,
	callGen uint64,
	opts ...DialOption,
) (*grpc.ClientConn, error) {
	completed := false
	defer func() {
		if !completed {
			c.mu.Lock()
			if c.inFlight[cacheKey] == call {
				delete(c.inFlight, cacheKey)
			}
			call.err = errors.New("rpc: client dial panicked")
			close(call.done)
			c.mu.Unlock()
		}
	}()

	conn, err := c.buildClientConn(cacheKey, target, useResolver, opts...)

	c.mu.Lock()
	if c.inFlight[cacheKey] == call {
		delete(c.inFlight, cacheKey)
	}
	if err == nil && c.closed {
		call.err = ErrClientClosed
		close(call.done)
		completed = true
		c.mu.Unlock()
		_ = conn.Close()
		return nil, ErrClientClosed
	}
	if err == nil && c.removedGen[cacheKey] != callGen {
		call.err = errDialSuperseded
		close(call.done)
		completed = true
		c.mu.Unlock()
		_ = conn.Close()
		return nil, errDialSuperseded
	}
	if err == nil {
		c.conns[cacheKey] = conn
	}
	call.conn, call.err = conn, err
	close(call.done)
	completed = true
	c.mu.Unlock()
	return conn, err
}

func (c *client) buildClientConn(serviceKey, target string, useResolver bool, opts ...DialOption) (*grpc.ClientConn, error) {
	cfg := c.defaultOpts
	cfg.grpcDialOptions = append([]grpc.DialOption(nil), c.defaultOpts.grpcDialOptions...)
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.optionErr != nil {
		return nil, cfg.optionErr
	}

	dialOpts := make([]grpc.DialOption, 0, len(cfg.grpcDialOptions)+6)
	dialOpts = append(dialOpts, grpc.WithTransportCredentials(cfg.transportCreds))

	// Unary 拦截器顺序：Logging -> Metrics -> ClientTimeout(仅 Unary) -> Retry -> 按服务隔离的 Breaker
	var unaryChain []grpc.UnaryClientInterceptor
	if cfg.logger != nil {
		unaryChain = append(unaryChain, middleware.ClientLogging(cfg.logger))
	}
	if cfg.metrics != nil {
		unaryChain = append(unaryChain, middleware.ClientMetrics(cfg.metrics))
	}
	if cfg.defaultTimeout > 0 {
		unaryChain = append(unaryChain, middleware.ClientTimeout(cfg.defaultTimeout))
	}
	if cfg.withRetry {
		unaryChain = append(unaryChain, retry.Interceptor(cfg.retryPolicy))
	}
	var cb breaker.CircuitBreaker
	if cfg.breakerOverridden {
		cb = cfg.breakerOverride
	} else if cfg.breakerFactory != nil {
		logicalName := strings.TrimPrefix(serviceKey, "addr:")
		cb = cfg.breakerFactory(logicalName)
	}
	if cb != nil {
		unaryChain = append(unaryChain, breaker.Interceptor(cb))
	}
	if len(unaryChain) > 0 {
		dialOpts = append(dialOpts, grpc.WithChainUnaryInterceptor(unaryChain...))
	}

	// Stream 拦截器：Logging -> Metrics（刻意不包含 ClientTimeout，避免误杀长连接流）
	var streamChain []grpc.StreamClientInterceptor
	if cfg.logger != nil {
		streamChain = append(streamChain, middleware.StreamClientLogging(cfg.logger))
	}
	if cfg.metrics != nil {
		streamChain = append(streamChain, middleware.StreamClientMetrics(cfg.metrics))
	}
	if len(streamChain) > 0 {
		dialOpts = append(dialOpts, grpc.WithChainStreamInterceptor(streamChain...))
	}

	if useResolver && c.resolverBuilder != nil {
		dialOpts = append(dialOpts, grpc.WithResolvers(c.resolverBuilder))
	}

	switch cfg.lb {
	case RoundRobin, PickFirst, WeightedRoundRobin:
		dialOpts = append(dialOpts, grpc.WithDefaultServiceConfig(fmt.Sprintf(`{"loadBalancingConfig":[{"%s":{}}]}`, cfg.lb)))
	}

	dialOpts = append(dialOpts, cfg.grpcDialOptions...)
	return grpc.NewClient(target, dialOpts...)
}

func (c *client) Remove(key string) error {
	c.mu.Lock()
	var connsToClose []*grpc.ClientConn
	for _, k := range []string{key, "addr:" + key} {
		if c.removedGen != nil {
			c.removedGen[k]++
		}
		if conn, ok := c.conns[k]; ok {
			delete(c.conns, k)
			if conn != nil {
				connsToClose = append(connsToClose, conn)
			}
		}
	}
	c.mu.Unlock()

	var errs []error
	for _, conn := range connsToClose {
		if err := conn.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

func (c *client) Close() error {
	c.closeOnce.Do(func() {
		c.mu.Lock()
		c.closed = true
		conns := c.conns
		c.conns = nil
		c.mu.Unlock()

		var errs []error
		for name, conn := range conns {
			if conn == nil {
				continue
			}
			if err := conn.Close(); err != nil {
				errs = append(errs, fmt.Errorf("close %s: %w", name, err))
			}
		}
		c.closeErr = errors.Join(errs...)
	})
	return c.closeErr
}

type clientConfig struct {
	discovery         naming.Discovery
	resolverOpts      []naming.ResolverOption
	resolverBuilder   grpcResolver.Builder
	transportSet      bool
	transportCreds    credentials.TransportCredentials
	lb                LoadBalancer
	breakerFactory    func(serviceName string) breaker.CircuitBreaker
	breakerOverride   breaker.CircuitBreaker
	breakerOverridden bool
	withRetry         bool
	retryPolicy       *retry.Policy
	defaultTimeout    time.Duration
	logger            *slog.Logger
	metrics           *metrics.Recorder
	grpcDialOptions   []grpc.DialOption
	optionErr         error
}

// ClientOption 配置 Client 全局默认行为。
type ClientOption func(*clientConfig)

// DialOption 覆盖单次建连（Conn / DialAddress）时的连接配置。
type DialOption func(*clientConfig)

// WithDiscovery 绑定 naming.Discovery 服务发现后端及可选过滤/同步配置。
func WithDiscovery(d naming.Discovery, opts ...naming.ResolverOption) ClientOption {
	return func(c *clientConfig) {
		c.discovery = d
		c.resolverOpts = append(c.resolverOpts, opts...)
	}
}

// WithResolverBuilder 绑定自定义 gRPC resolver.Builder（用于兼容外部发现适配）。
func WithResolverBuilder(b grpcResolver.Builder) ClientOption {
	return func(c *clientConfig) { c.resolverBuilder = b }
}

// WithTLS 严格设置客户端 TLS 传输凭据；传入 nil 将令 NewClient 返回 ErrNilTransportCredentials。
func WithTLS(creds credentials.TransportCredentials) ClientOption {
	return func(c *clientConfig) {
		if creds == nil {
			c.optionErr = ErrNilTransportCredentials
			return
		}
		c.transportSet = true
		c.transportCreds = creds
	}
}

// WithInsecure 显式声明允许明文传输（仅推荐用于开发或内网 Service Mesh 场景）。
func WithInsecure() ClientOption {
	return func(c *clientConfig) {
		c.transportSet = true
		c.transportCreds = insecure.NewCredentials()
	}
}

// WithLB 设置默认负载均衡策略（默认 RoundRobin）。
func WithLB(lb LoadBalancer) ClientOption {
	return func(c *clientConfig) { c.lb = lb }
}

// WithDefaultBreaker 为每个目标服务自动创建独立熔断器实例，彻底避免服务间熔断串扰。
func WithDefaultBreaker(opts ...breaker.Option) ClientOption {
	cloned := append([]breaker.Option(nil), opts...)
	return func(c *clientConfig) {
		c.breakerFactory = func(string) breaker.CircuitBreaker {
			return breaker.NewCircuitBreaker(cloned...)
		}
	}
}

// WithBreakerFactory 自定义按服务名构造熔断器的工厂函数。
func WithBreakerFactory(factory func(serviceName string) breaker.CircuitBreaker) ClientOption {
	return func(c *clientConfig) { c.breakerFactory = factory }
}

// WithRetry 设置默认重试策略（传 nil 时使用 retry.DefaultRetryPolicy）。
func WithRetry(policy *retry.Policy) ClientOption {
	return func(c *clientConfig) {
		c.withRetry = true
		c.retryPolicy = policy
	}
}

// WithDefaultTimeout 设置一元 RPC 默认超时（仅在调用方未设置 context deadline 时生效；不作用于流式 RPC）。
func WithDefaultTimeout(d time.Duration) ClientOption {
	return func(c *clientConfig) { c.defaultTimeout = d }
}

// WithClientLogger 设置客户端结构化日志器。
func WithClientLogger(log *slog.Logger) ClientOption {
	return func(c *clientConfig) { c.logger = log }
}

// WithClientMetrics 设置客户端指标采集器。
func WithClientMetrics(rec *metrics.Recorder) ClientOption {
	return func(c *clientConfig) { c.metrics = rec }
}

// WithClientKeepalive 设置客户端连接保活与建连退避参数。
func WithClientKeepalive(keepaliveTime, timeout time.Duration, backoffConf backoff.Config) ClientOption {
	return func(c *clientConfig) {
		c.grpcDialOptions = append(c.grpcDialOptions,
			grpc.WithConnectParams(grpc.ConnectParams{
				Backoff:           backoffConf,
				MinConnectTimeout: timeout,
			}),
			grpc.WithKeepaliveParams(keepalive.ClientParameters{
				Time:                keepaliveTime,
				Timeout:             timeout,
				PermitWithoutStream: true,
			}),
		)
	}
}

// WithGRPCDialOptions 追加原生 grpc.DialOption。
func WithGRPCDialOptions(opts ...grpc.DialOption) ClientOption {
	return func(c *clientConfig) { c.grpcDialOptions = append(c.grpcDialOptions, opts...) }
}

// WithDialLB 在单次建连时覆盖负载均衡策略。
func WithDialLB(lb LoadBalancer) DialOption {
	return func(c *clientConfig) { c.lb = lb }
}

// WithDialBreaker 在单次建连时指定专用熔断器实例；传入 nil 显式禁用该连接的熔断器。
func WithDialBreaker(cb breaker.CircuitBreaker) DialOption {
	return func(c *clientConfig) {
		c.breakerOverridden = true
		c.breakerOverride = cb
	}
}

// WithDialRetry 在单次建连时覆盖重试策略；传入 nil 显式禁用该连接的重试。
func WithDialRetry(policy *retry.Policy) DialOption {
	return func(c *clientConfig) {
		if policy == nil {
			c.withRetry = false
			c.retryPolicy = nil
			return
		}
		c.withRetry = true
		c.retryPolicy = policy
	}
}

// WithDialTimeout 在单次建连时覆盖默认一元超时；传入 <= 0 显式禁用该连接的默认超时。
func WithDialTimeout(d time.Duration) DialOption {
	return func(c *clientConfig) { c.defaultTimeout = d }
}

// WithDialGRPCOptions 在单次建连时追加原生 grpc.DialOption。
func WithDialGRPCOptions(opts ...grpc.DialOption) DialOption {
	return func(c *clientConfig) { c.grpcDialOptions = append(c.grpcDialOptions, opts...) }
}
