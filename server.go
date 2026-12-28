package rpc

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	rpcError "github.com/goairix/rpc/errors"
	"github.com/goairix/rpc/health"
	"github.com/goairix/rpc/limiter"
	"github.com/goairix/rpc/metrics"
	"github.com/goairix/rpc/middleware"
	"github.com/goairix/rpc/naming"
)

// Server 统一 gRPC 服务端接口，支持可选服务注册、外部监听器与带超时的优雅停机。
type Server interface {
	Serve() error
	ServeListener(net.Listener) error
	Shutdown(ctx context.Context) error
	GRPCServer() *grpc.Server
}

type registeredService struct {
	instance naming.Instance
}

type server struct {
	listenAddr         string
	advertiseAddr      string
	registrar          naming.Registrar
	closeRegistrar     bool
	grpcServer         *grpc.Server
	healthServer       *health.Server
	logger             *slog.Logger
	serviceReflection  bool
	reflectionOnce     sync.Once
	shutdownDrainDelay time.Duration
	onStatusChange     []func(naming.Instance)

	mu            sync.Mutex
	boundAddr     string
	serving       bool
	shuttingDown  bool
	services      []registeredService
	registrations []naming.Registration

	shutdownOnce    sync.Once
	forceStopOnce   sync.Once
	forceStopSignal chan struct{}
	shutdownDone    chan struct{}
	deregisterDone  chan struct{}
	deregisterErr   error // 关闭 deregisterDone 后可读
}

// NewServer 创建统一的 gRPC 服务端。不传入 WithRegistry 时仅运行本地监听，不进行服务注册。
func NewServer(opts ...ServerOption) (Server, error) {
	cfg := &serverConfig{}
	for _, opt := range opts {
		if opt != nil {
			opt(cfg)
		}
	}
	if cfg.optionErr != nil {
		return nil, cfg.optionErr
	}

	chain := []middleware.UnaryServerInterceptor{
		middleware.Recovery(cfg.logger),
		middleware.Logging(cfg.logger),
		middleware.Metrics(cfg.metrics),
		middleware.UnaryServerInterceptor(rpcError.ErrorHandlingInterceptor(cfg.sanitizeErrors)),
	}
	streamChain := []grpc.StreamServerInterceptor{
		middleware.StreamRecovery(cfg.logger),
		middleware.StreamLogging(cfg.logger),
		middleware.StreamMetrics(cfg.metrics),
		rpcError.StreamErrorHandlingInterceptor(cfg.sanitizeErrors),
	}

	if cfg.maxInFlight > 0 {
		cl := limiter.NewConcurrencyLimiter(cfg.maxInFlight)
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.ConcurrencyLimitInterceptor(cl)))
		streamChain = append(streamChain, limiter.StreamConcurrencyLimitInterceptor(cl))
	}
	if cfg.methodLimiter != nil {
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.MethodRateLimitInterceptor(cfg.methodLimiter)))
		streamChain = append(streamChain, limiter.StreamMethodRateLimitInterceptor(cfg.methodLimiter))
	}
	if cfg.rateLimiter != nil {
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.RateLimitInterceptor(cfg.rateLimiter)))
		streamChain = append(streamChain, limiter.StreamRateLimitInterceptor(cfg.rateLimiter))
	}

	grpcOpts := make([]grpc.ServerOption, 0, len(cfg.grpcServerOptions)+2)
	grpcOpts = append(grpcOpts,
		grpc.ChainUnaryInterceptor(middleware.Chain(chain...)),
		grpc.ChainStreamInterceptor(middleware.StreamChain(streamChain...)),
	)
	grpcOpts = append(grpcOpts, cfg.grpcServerOptions...)

	healthSrv := health.NewServer()
	s := &server{
		listenAddr:         cfg.listenAddr,
		advertiseAddr:      cfg.advertiseAddr,
		registrar:          cfg.registrar,
		closeRegistrar:     cfg.closeRegistrar,
		grpcServer:         grpc.NewServer(grpcOpts...),
		healthServer:       healthSrv,
		logger:             cfg.logger,
		serviceReflection:  cfg.reflection,
		shutdownDrainDelay: cfg.shutdownDrainDelay,
		onStatusChange:     slices.Clone(cfg.onStatusChange),
		forceStopSignal:    make(chan struct{}),
	}
	grpc_health_v1.RegisterHealthServer(s.grpcServer, healthSrv)
	return s, nil
}

// RegisterService 编译期类型安全地将业务实现注册到 Server，并按需登记到注册中心。
// 若 ServeListener 尚未启动，注册发布将延迟至监听器绑定成功后执行（支持 :0 动态端口并消除启动竞态）。
func RegisterService[T any](
	s Server,
	registerFn func(grpc.ServiceRegistrar, T),
	impl T,
	opts ...ServiceOption,
) error {
	if s == nil {
		return errors.New("rpc: nil server")
	}
	if registerFn == nil {
		return errors.New("rpc: nil grpc register function")
	}

	var svcCfg serviceConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&svcCfg)
		}
	}
	if svcCfg.name != "" {
		if err := naming.ValidateServiceName(svcCfg.name); err != nil {
			return err
		}
	}

	registerFn(s.GRPCServer(), impl)

	srv, ok := s.(*server)
	if !ok {
		return nil
	}

	if svcCfg.name != "" && srv.healthServer != nil {
		srv.healthServer.SetServingStatus(svcCfg.name, grpc_health_v1.HealthCheckResponse_SERVING)
	}

	if srv.registrar == nil || svcCfg.name == "" {
		return nil
	}

	inst := naming.Instance{
		ServiceName: svcCfg.name,
		Version:     svcCfg.version,
		Env:         svcCfg.env,
		Weight:      svcCfg.weight,
		Status:      naming.StatusUp,
		Tags:        slices.Clone(svcCfg.tags),
		Metadata:    maps.Clone(svcCfg.metadata),
	}

	srv.mu.Lock()
	if srv.shuttingDown {
		srv.mu.Unlock()
		return errors.New("rpc: server is shutting down")
	}
	srv.services = append(srv.services, registeredService{instance: inst})
	alreadyServing := srv.serving
	publishAddr := srv.resolvePublishAddrLocked()
	srv.mu.Unlock()

	if alreadyServing {
		return srv.publishOne(context.Background(), inst, publishAddr)
	}
	return nil
}

func (s *server) GRPCServer() *grpc.Server {
	return s.grpcServer
}

func (s *server) Serve() error {
	addr := s.listenAddr
	if addr == "" {
		addr = ":0"
	}
	lis, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.serveListener(lis, true)
}

func (s *server) ServeListener(lis net.Listener) error {
	return s.serveListener(lis, false)
}

func (s *server) serveListener(lis net.Listener, ownListener bool) error {
	if lis == nil {
		return errors.New("rpc: nil listener")
	}
	if s.serviceReflection {
		s.reflectionOnce.Do(func() { reflection.Register(s.grpcServer) })
	}

	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		if ownListener {
			_ = lis.Close()
		}
		return errors.New("rpc: server is shutting down")
	}
	s.boundAddr = lis.Addr().String()
	s.serving = true
	pending := slices.Clone(s.services)
	publishAddr := s.resolvePublishAddrLocked()
	s.mu.Unlock()

	if s.registrar != nil {
		for _, svc := range pending {
			if err := s.publishOne(context.Background(), svc.instance, publishAddr); err != nil {
				deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
				_ = s.deregisterAll(deregCtx)
				cancel()
				if ownListener {
					_ = lis.Close()
				}
				return fmt.Errorf("rpc: register service %s: %w", svc.instance.ServiceName, err)
			}
		}
	}

	return s.grpcServer.Serve(lis)
}

func (s *server) resolvePublishAddrLocked() string {
	if s.advertiseAddr != "" {
		return s.advertiseAddr
	}
	if s.boundAddr != "" {
		return s.boundAddr
	}
	return s.listenAddr
}

func (s *server) publishOne(ctx context.Context, inst naming.Instance, addr string) error {
	inst.Address = addr
	var regOpts []naming.RegisterOption
	if len(s.onStatusChange) > 0 {
		cbs := slices.Clone(s.onStatusChange)
		regOpts = append(regOpts, naming.WithOnChange(func(updated naming.Instance) {
			for _, cb := range cbs {
				if cb != nil {
					cb(updated.Clone())
				}
			}
		}))
	}
	reg, err := s.registrar.Register(ctx, inst, regOpts...)
	if err != nil {
		return err
	}
	s.mu.Lock()
	if s.shuttingDown {
		s.mu.Unlock()
		deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = reg.Deregister(deregCtx)
		return errors.New("rpc: server is shutting down")
	}
	s.registrations = append(s.registrations, reg)
	s.mu.Unlock()
	return nil
}

func (s *server) deregisterAll(ctx context.Context) error {
	s.mu.Lock()
	regs := s.registrations
	s.registrations = nil
	s.mu.Unlock()

	var (
		mu   sync.Mutex
		errs []error
		wg   sync.WaitGroup
	)
	for _, reg := range regs {
		if reg == nil {
			continue
		}
		wg.Add(1)
		go func(r naming.Registration) {
			defer wg.Done()
			if err := r.Deregister(ctx); err != nil {
				mu.Lock()
				errs = append(errs, err)
				mu.Unlock()
			}
		}(reg)
	}
	wg.Wait()
	if s.closeRegistrar && s.registrar != nil {
		if err := s.registrar.Close(); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}

// Shutdown 标记健康检查 NOT_SERVING、注销服务实例、按需排空并优雅停服；ctx 超时或取消时强制停服。
func (s *server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		s.shuttingDown = true
		s.mu.Unlock()

		if s.healthServer != nil {
			s.healthServer.Shutdown()
		}
		s.deregisterDone = make(chan struct{})
		s.shutdownDone = make(chan struct{})
		deregTimeout := 10 * time.Second
		if deadline, ok := ctx.Deadline(); ok {
			if remaining := time.Until(deadline); remaining > 0 && remaining < deregTimeout {
				deregTimeout = remaining
			}
		}
		go func() {
			deregCtx, cancel := context.WithTimeout(context.Background(), deregTimeout)
			s.deregisterErr = s.deregisterAll(deregCtx)
			cancel()
			close(s.deregisterDone)
		}()
		go func() {
			if s.shutdownDrainDelay > 0 {
				timer := time.NewTimer(s.shutdownDrainDelay)
				select {
				case <-timer.C:
				case <-s.forceStopSignal:
					timer.Stop()
				}
			}
			s.grpcServer.GracefulStop()
			<-s.deregisterDone
			close(s.shutdownDone)
		}()
	})

	select {
	case <-s.shutdownDone:
		return s.deregisterErr
	default:
	}
	select {
	case <-s.shutdownDone:
		return s.deregisterErr
	case <-ctx.Done():
		s.forceStopOnce.Do(func() {
			close(s.forceStopSignal)
			go s.grpcServer.Stop()
		})
		select {
		case <-s.deregisterDone:
			return errors.Join(ctx.Err(), s.deregisterErr)
		default:
			return ctx.Err()
		}
	}
}

type serverConfig struct {
	listenAddr         string
	advertiseAddr      string
	registrar          naming.Registrar
	closeRegistrar     bool
	logger             *slog.Logger
	metrics            *metrics.Recorder
	rateLimiter        limiter.RateLimiter
	methodLimiter      *limiter.MethodLimiter
	maxInFlight        int
	reflection         bool
	sanitizeErrors     bool
	shutdownDrainDelay time.Duration
	onStatusChange     []func(naming.Instance)
	grpcServerOptions  []grpc.ServerOption
	optionErr          error
}

// ServerOption 配置 Server。
type ServerOption func(*serverConfig)

// WithAddress 设置监听地址（如 ":9000" 或 "127.0.0.1:0"）。
func WithAddress(addr string) ServerOption {
	return func(c *serverConfig) { c.listenAddr = addr }
}

// WithAdvertiseAddress 设置注册到注册中心的对外可达地址（缺省使用监听器实际绑定地址）。
func WithAdvertiseAddress(addr string) ServerOption {
	return func(c *serverConfig) { c.advertiseAddr = addr }
}

// WithRegistry 绑定服务注册中心。
func WithRegistry(r naming.Registrar) ServerOption {
	return func(c *serverConfig) { c.registrar = r }
}

// WithCloseRegistryOnShutdown 设置在 Server.Shutdown 时是否同时关闭 Registrar 自身（默认仅注销本服务实例）。
func WithCloseRegistryOnShutdown(closeOnShutdown bool) ServerOption {
	return func(c *serverConfig) { c.closeRegistrar = closeOnShutdown }
}

// WithLogger 设置服务端结构化日志器。
func WithLogger(log *slog.Logger) ServerOption {
	return func(c *serverConfig) { c.logger = log }
}

// WithMetrics 设置服务端实例级指标采集器。
func WithMetrics(rec *metrics.Recorder) ServerOption {
	return func(c *serverConfig) { c.metrics = rec }
}

// WithLimiter 设置全局限流器（同时作用于 Unary 与 Stream，自动放行健康检查）。
func WithLimiter(l limiter.RateLimiter) ServerOption {
	return func(c *serverConfig) { c.rateLimiter = l }
}

// WithMethodLimiter 设置按 FullMethod 维度限流器（同时作用于 Unary 与 Stream，自动放行健康检查）。
func WithMethodLimiter(ml *limiter.MethodLimiter) ServerOption {
	return func(c *serverConfig) { c.methodLimiter = ml }
}

// WithMaxInFlight 设置最大并发在途请求数限制（自动放行健康检查）。
func WithMaxInFlight(maxInFlight int) ServerOption {
	return func(c *serverConfig) { c.maxInFlight = maxInFlight }
}

// WithServerTLS 设置服务端 TLS/mTLS 凭据；传入 nil 会令 NewServer 返回错误。
func WithServerTLS(creds credentials.TransportCredentials) ServerOption {
	return func(c *serverConfig) {
		if creds == nil {
			c.optionErr = ErrNilTransportCredentials
			return
		}
		c.grpcServerOptions = append(c.grpcServerOptions, grpc.Creds(creds))
	}
}

// WithServerLimits 设置消息体积与并发流上限，防范大包与连接耗尽攻击。
func WithServerLimits(maxRecvMsgSize, maxSendMsgSize int, maxConcurrentStreams uint32) ServerOption {
	return func(c *serverConfig) {
		if maxRecvMsgSize > 0 {
			c.grpcServerOptions = append(c.grpcServerOptions, grpc.MaxRecvMsgSize(maxRecvMsgSize))
		}
		if maxSendMsgSize > 0 {
			c.grpcServerOptions = append(c.grpcServerOptions, grpc.MaxSendMsgSize(maxSendMsgSize))
		}
		if maxConcurrentStreams > 0 {
			c.grpcServerOptions = append(c.grpcServerOptions, grpc.MaxConcurrentStreams(maxConcurrentStreams))
		}
	}
}

// WithServerKeepalive 设置服务端 HTTP/2 Keepalive 策略。
func WithServerKeepalive(ep keepalive.EnforcementPolicy, sp keepalive.ServerParameters) ServerOption {
	return func(c *serverConfig) {
		c.grpcServerOptions = append(c.grpcServerOptions,
			grpc.KeepaliveEnforcementPolicy(ep),
			grpc.KeepaliveParams(sp),
		)
	}
}

// WithReflection 启用或关闭 gRPC Server Reflection（生产环境建议关闭）。
func WithReflection(enabled bool) ServerOption {
	return func(c *serverConfig) { c.reflection = enabled }
}

// WithSanitizeErrors 开启后对未知内部错误返回通用脱敏文案。
func WithSanitizeErrors(enabled bool) ServerOption {
	return func(c *serverConfig) { c.sanitizeErrors = enabled }
}

// WithShutdownDrainDelay 设置 Shutdown 标记 NOT_SERVING 与注销实例后、调用 GracefulStop 前的排空等待时间。
func WithShutdownDrainDelay(delay time.Duration) ServerOption {
	return func(c *serverConfig) {
		if delay > 0 {
			c.shutdownDrainDelay = delay
		}
	}
}

// WithOnStatusChange 注册外部控制面变更实例元数据时的回调。
func WithOnStatusChange(cb func(naming.Instance)) ServerOption {
	return func(c *serverConfig) {
		if cb != nil {
			c.onStatusChange = append(c.onStatusChange, cb)
		}
	}
}

// WithGRPCOptions 追加自定义原生 grpc.ServerOption。
func WithGRPCOptions(opts ...grpc.ServerOption) ServerOption {
	return func(c *serverConfig) {
		c.grpcServerOptions = append(c.grpcServerOptions, opts...)
	}
}

type serviceConfig struct {
	name     string
	version  string
	env      string
	weight   int
	tags     []string
	metadata map[string]string
}

// ServiceOption 配置单次 RegisterService 的服务元数据。
type ServiceOption func(*serviceConfig)

func WithServiceName(name string) ServiceOption  { return func(c *serviceConfig) { c.name = name } }
func WithServiceVersion(v string) ServiceOption  { return func(c *serviceConfig) { c.version = v } }
func WithServiceEnv(env string) ServiceOption    { return func(c *serviceConfig) { c.env = env } }
func WithServiceWeight(weight int) ServiceOption { return func(c *serviceConfig) { c.weight = weight } }
func WithServiceTags(tags ...string) ServiceOption {
	return func(c *serviceConfig) { c.tags = append(c.tags, tags...) }
}
func WithServiceMetadata(kv map[string]string) ServiceOption {
	return func(c *serviceConfig) {
		if len(kv) > 0 {
			if c.metadata == nil {
				c.metadata = make(map[string]string, len(kv))
			}
			maps.Copy(c.metadata, kv)
		}
	}
}
