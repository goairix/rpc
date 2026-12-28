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

// Server 统一 gRPC 服务端接口，支持可选服务注册、外部监听器、提前摘流与带超时的优雅停机。
type Server interface {
	Serve() error
	ServeListener(net.Listener) error
	// Drain 幂等触发服务端摘流：标记健康检查 NOT_SERVING、注销注册中心并记录摘除完成时间。
	// Drain 不关闭监听端口，也不中断在途 RPC，可在 K8s preStop 阶段提前调用。
	Drain(ctx context.Context) error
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

	mu              sync.Mutex
	boundAddr       string
	serving         bool
	draining        bool
	pendingServices []registeredService
	pendingSet      map[string]struct{}
	publishedSet    map[string]struct{}
	registrations   map[string]naming.Registration

	drainCtx       context.Context
	drainCancel    context.CancelFunc
	publishWG      sync.WaitGroup
	drainOnce      sync.Once
	drainedAt      time.Time // 关闭 deregisterDone 前写入，关闭后只读
	deregisterDone chan struct{}
	deregisterErr  error // 关闭 deregisterDone 后可读

	shutdownOnce    sync.Once
	forceStopOnce   sync.Once
	forceStopSignal chan struct{}
	shutdownDone    chan struct{}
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

	// 拦截器顺序（自外向内）：
	// Metrics -> Recovery -> ErrorHandling -> Logging -> MethodLimiter -> RateLimiter -> ConcurrencyLimiter -> Handler
	// 1) Metrics 在最外层，保证 panic 请求也能正确计入指标；
	// 2) Logging 在 ErrorHandling 内侧，保证开启 WithSanitizeErrors(true) 时服务端日志仍保留原始根因；
	// 3) 速率限流在 ConcurrencyLimiter 之前，避免洪水请求无效竞争并发槽。
	chain := []middleware.UnaryServerInterceptor{
		middleware.Metrics(cfg.metrics),
		middleware.Recovery(cfg.logger),
		middleware.UnaryServerInterceptor(rpcError.ErrorHandlingInterceptor(cfg.sanitizeErrors)),
		middleware.Logging(cfg.logger),
	}
	streamChain := []grpc.StreamServerInterceptor{
		middleware.StreamMetrics(cfg.metrics),
		middleware.StreamRecovery(cfg.logger),
		rpcError.StreamErrorHandlingInterceptor(cfg.sanitizeErrors),
		middleware.StreamLogging(cfg.logger),
	}

	if cfg.methodLimiter != nil {
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.MethodRateLimitInterceptor(cfg.methodLimiter)))
		streamChain = append(streamChain, limiter.StreamMethodRateLimitInterceptor(cfg.methodLimiter))
	}
	if cfg.rateLimiter != nil {
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.RateLimitInterceptor(cfg.rateLimiter)))
		streamChain = append(streamChain, limiter.StreamRateLimitInterceptor(cfg.rateLimiter))
	}
	if cfg.maxInFlight > 0 {
		cl := limiter.NewConcurrencyLimiter(cfg.maxInFlight)
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.ConcurrencyLimitInterceptor(cl)))
		streamChain = append(streamChain, limiter.StreamConcurrencyLimitInterceptor(cl))
	}

	grpcOpts := make([]grpc.ServerOption, 0, len(cfg.grpcServerOptions)+2)
	grpcOpts = append(grpcOpts,
		grpc.ChainUnaryInterceptor(middleware.Chain(chain...)),
		grpc.ChainStreamInterceptor(middleware.StreamChain(streamChain...)),
	)
	grpcOpts = append(grpcOpts, cfg.grpcServerOptions...)

	healthSrv := health.NewServer()
	drainCtx, drainCancel := context.WithCancel(context.Background())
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
		pendingSet:         make(map[string]struct{}),
		publishedSet:       make(map[string]struct{}),
		registrations:      make(map[string]naming.Registration),
		drainCtx:           drainCtx,
		drainCancel:        drainCancel,
		deregisterDone:     make(chan struct{}),
		forceStopSignal:    make(chan struct{}),
		shutdownDone:       make(chan struct{}),
	}
	grpc_health_v1.RegisterHealthServer(s.grpcServer, healthSrv)
	return s, nil
}

// RegisterService 编译期类型安全地将业务实现注册到 Server，并按需登记到注册中心。
// 必须在 Serve / ServeListener 启动之前调用；服务健康状态（SERVING）与注册发布将延迟至监听器绑定成功后执行（支持 :0 动态端口并消除启动竞态）。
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

	srv, ok := s.(*server)
	if !ok {
		registerFn(s.GRPCServer(), impl)
		return nil
	}

	srv.mu.Lock()
	defer srv.mu.Unlock()
	if srv.draining {
		return errors.New("rpc: server is draining")
	}
	if srv.serving {
		return errors.New("rpc: cannot register service after serve has started")
	}

	registerFn(srv.grpcServer, impl)

	if svcCfg.name == "" {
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
	if _, exists := srv.pendingSet[inst.ServiceName]; !exists {
		srv.pendingSet[inst.ServiceName] = struct{}{}
		srv.pendingServices = append(srv.pendingServices, registeredService{instance: inst})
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
	if s.draining {
		s.mu.Unlock()
		if ownListener {
			_ = lis.Close()
		}
		return errors.New("rpc: server is draining")
	}
	s.boundAddr = lis.Addr().String()
	s.serving = true
	pending := s.pendingServices
	s.pendingServices = nil
	clear(s.pendingSet)
	publishAddr := s.resolvePublishAddrLocked()
	s.mu.Unlock()

	published := make([]string, 0, len(pending))
	for _, svc := range pending {
		s.mu.Lock()
		if s.draining {
			s.serving = false
			s.mu.Unlock()
			if ownListener {
				_ = lis.Close()
			}
			return errors.New("rpc: server is draining")
		}
		if _, exists := s.publishedSet[svc.instance.ServiceName]; exists {
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()

		pubCtx, pubCancel := context.WithTimeout(s.drainCtx, 15*time.Second)
		err := s.publishOne(pubCtx, svc.instance, publishAddr)
		pubCancel()
		if err != nil {
			s.mu.Lock()
			drainingNow := s.draining
			s.serving = false
			if !drainingNow {
				for _, m := range pending {
					if _, exists := s.pendingSet[m.instance.ServiceName]; !exists {
						s.pendingSet[m.instance.ServiceName] = struct{}{}
						s.pendingServices = append(s.pendingServices, m)
					}
				}
			}
			s.mu.Unlock()
			var rollbackErr error
			if !drainingNow {
				rollbackErr = s.rollbackPublished(published)
			}
			if ownListener {
				_ = lis.Close()
			}
			if drainingNow {
				return errors.New("rpc: server is draining")
			}
			regErr := fmt.Errorf("rpc: register service %s: %w", svc.instance.ServiceName, err)
			if rollbackErr != nil {
				return errors.Join(regErr, rollbackErr)
			}
			return regErr
		}
		published = append(published, svc.instance.ServiceName)
	}

	s.mu.Lock()
	draining := s.draining
	if draining {
		s.serving = false
	}
	s.mu.Unlock()
	if draining {
		if ownListener {
			_ = lis.Close()
		}
		return errors.New("rpc: server is draining")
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
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return errors.New("rpc: server is draining")
	}
	s.publishWG.Add(1)
	s.mu.Unlock()
	defer s.publishWG.Done()

	var reg naming.Registration
	if s.registrar != nil {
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
		var err error
		reg, err = s.registrar.Register(ctx, inst, regOpts...)
		if err != nil {
			return err
		}
	}

	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		if reg != nil {
			deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = reg.Deregister(deregCtx)
		}
		return errors.New("rpc: server is draining")
	}
	if _, exists := s.publishedSet[inst.ServiceName]; exists {
		existingReg := s.registrations[inst.ServiceName]
		s.mu.Unlock()
		if reg != nil && reg != existingReg {
			deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_ = reg.Deregister(deregCtx)
		}
		return nil
	}
	s.publishedSet[inst.ServiceName] = struct{}{}
	if reg != nil {
		s.registrations[inst.ServiceName] = reg
	}
	if s.healthServer != nil && inst.ServiceName != "" {
		s.healthServer.SetServingStatus(inst.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	}
	s.mu.Unlock()
	return nil
}

func (s *server) rollbackPublished(serviceNames []string) error {
	if len(serviceNames) == 0 {
		return nil
	}
	deregCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	var errs []error
	for i := len(serviceNames) - 1; i >= 0; i-- {
		name := serviceNames[i]
		s.mu.Lock()
		delete(s.publishedSet, name)
		reg := s.registrations[name]
		delete(s.registrations, name)
		s.mu.Unlock()

		if s.healthServer != nil && name != "" {
			s.healthServer.SetServingStatus(name, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		}
		if reg != nil {
			if err := reg.Deregister(deregCtx); err != nil {
				errs = append(errs, err)
			}
		}
	}
	return errors.Join(errs...)
}

func (s *server) deregisterAll(ctx context.Context) error {
	s.mu.Lock()
	regs := make([]naming.Registration, 0, len(s.registrations))
	for _, reg := range s.registrations {
		regs = append(regs, reg)
	}
	clear(s.registrations)
	clear(s.publishedSet)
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

func (s *server) startDrain() {
	s.drainOnce.Do(func() {
		s.mu.Lock()
		s.draining = true
		s.mu.Unlock()
		s.drainCancel()

		if s.healthServer != nil {
			s.healthServer.Shutdown()
		}
		go func() {
			// 等待在途 publishOne 取消并回滚，防止先关 registrar 留下孤儿实例
			s.publishWG.Wait()
			deregCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			s.deregisterErr = s.deregisterAll(deregCtx)
			cancel()
			s.drainedAt = time.Now()
			close(s.deregisterDone)
		}()
	})
}

// Drain 幂等触发服务端摘流：标记健康检查 NOT_SERVING、注销注册中心并记录摘除完成时间。
// Drain 不关闭监听端口，也不中断在途 RPC，可在 K8s preStop 阶段提前调用。
func (s *server) Drain(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.startDrain()

	select {
	case <-s.deregisterDone:
		return s.deregisterErr
	default:
	}
	select {
	case <-s.deregisterDone:
		return s.deregisterErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

// Shutdown 标记健康检查 NOT_SERVING、等待注销注册中心、补足剩余传播静默窗口后优雅停服；ctx 超时或取消时强制停服。
func (s *server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.shutdownOnce.Do(func() {
		s.startDrain()
		go func() {
			forced := false
			select {
			case <-s.deregisterDone:
			case <-s.forceStopSignal:
				forced = true
			}
			if !forced {
				select {
				case <-s.forceStopSignal:
					forced = true
				default:
				}
			}
			if !forced && s.shutdownDrainDelay > 0 {
				if remain := s.shutdownDrainDelay - time.Since(s.drainedAt); remain > 0 {
					timer := time.NewTimer(remain)
					select {
					case <-timer.C:
					case <-s.forceStopSignal:
						timer.Stop()
					}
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
