package rpc

import (
	"context"
	"errors"
	"fmt"
	"net"
	"reflect"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"

	"github.com/goairix/rpc/config"
	rpcError "github.com/goairix/rpc/errors"
	"github.com/goairix/rpc/health"
	"github.com/goairix/rpc/limiter"
	"github.com/goairix/rpc/logger"
	"github.com/goairix/rpc/metadata"
	"github.com/goairix/rpc/middleware"
	"github.com/goairix/rpc/naming"
)

// Server grpc服务
type Server interface {
	RegisterService(serviceMetadata metadata.ServiceRegister, grpcRegister interface{}) error
	Serve() error

	// Shutdown 停止接收新 RPC 并等待在途请求完成。等待期间 ctx 超时或被取消时，触发强制停服并返回。
	Shutdown(ctx context.Context) error

	// Stop 等待在途 RPC 完成后停服。
	//
	// Deprecated: 请使用 [Server.Shutdown]，通过 context 控制停机期限。
	Stop() error
}

// Drainer 定义支持提前摘流的服务端能力。
type Drainer interface {
	// Drain 幂等触发服务端摘流：
	// 1. 将 grpc_health_v1 所有服务状态置为 NOT_SERVING；
	// 2. 注销注册中心（响应 ctx 超时/取消）；
	// 3. 记录注册中心摘除完成时间，供后续 Shutdown 补足剩余传播静默窗口。
	// 注意：Drain 不关闭监听端口，也不中断在途 RPC，可在 K8s preStop 阶段提前调用。
	Drain(ctx context.Context) error
}

// LocalServer 绑定本地业务服务，由调用方提供监听器。
type LocalServer interface {
	Bind(service any, grpcRegister any) error
	ServeListener(net.Listener) error
	Shutdown(context.Context) error
}

type server struct {
	serviceAddr        string
	registry           naming.Registry
	grpcServer         *grpc.Server
	healthServer       *health.Server
	config             *config.ServerConfig
	reflectionOnce     sync.Once
	shutdownDrainDelay time.Duration

	mu              sync.Mutex
	serving         bool
	draining        bool
	pendingServices []metadata.ServiceRegisterMetadata
	pendingSet      map[string]struct{}
	publishedSet    map[string]struct{}

	drainOnce      sync.Once
	drainedAt      time.Time // 关闭 registryClosed 前写入，关闭后只读。
	registryClosed chan struct{}
	registryErr    error // 关闭 registryClosed 后可读。

	shutdownOnce    sync.Once
	forceStopOnce   sync.Once
	forceStopSignal chan struct{}
	shutdownDone    chan struct{}
}

// NewLocalServer 使用与 NewServer 相同的传输选项创建本地服务。
// WithServerOnStatusChange 仅适用于 NewServer。
func NewLocalServer(conf *config.ServerConfig, opts ...ServerOption) LocalServer {
	return newServer(conf, nil, opts...)
}

func NewServer(conf *config.ServerConfig, registry naming.Registry, opts ...ServerOption) Server {
	return newServer(conf, registry, opts...)
}

func newServer(conf *config.ServerConfig, registry naming.Registry, opts ...ServerOption) *server {
	if conf == nil {
		conf = &config.ServerConfig{}
	}
	options := &serverOption{}
	for _, opt := range opts {
		if opt != nil {
			opt(options)
		}
	}

	// 添加默认中间件
	chain := []middleware.UnaryServerInterceptor{
		middleware.Recovery(),
		middleware.Logging(logger.Logger()),
		middleware.Metrics(),
		middleware.UnaryServerInterceptor(rpcError.ErrorHandlingInterceptorWithSanitize(options.sanitizeErrors)), // 添加错误处理
	}

	// 添加限流中间件
	if options.withLimiter && options.rateLimiter != nil {
		chain = append(chain, middleware.UnaryServerInterceptor(limiter.RateLimitInterceptor(options.rateLimiter)))
	}

	// 添加默认流式中间件
	streamChain := []grpc.StreamServerInterceptor{
		middleware.StreamRecovery(),
		middleware.StreamLogging(logger.Logger()),
		middleware.StreamMetrics(),
		rpcError.StreamErrorHandlingInterceptorWithSanitize(options.sanitizeErrors),
	}
	if options.withLimiter && options.rateLimiter != nil {
		streamChain = append(streamChain, limiter.StreamRateLimitInterceptor(options.rateLimiter))
	}

	// 使用 Chain 选项前置默认拦截器，避免与调用方传入的 UnaryInterceptor/ChainUnaryInterceptor 冲突，
	// 同时保证 Recovery、Logging、Metrics 包裹业务自定义拦截器。
	grpcServerOptions := make([]grpc.ServerOption, 0, len(options.grpcServerOptions)+2)
	grpcServerOptions = append(grpcServerOptions,
		grpc.ChainUnaryInterceptor(middleware.Chain(chain...)),
		grpc.ChainStreamInterceptor(middleware.StreamChain(streamChain...)),
	)
	grpcServerOptions = append(grpcServerOptions, options.grpcServerOptions...)

	healthServer := health.NewServer()
	s := &server{
		serviceAddr:        conf.ServiceAddr,
		registry:           registry,
		config:             conf,
		grpcServer:         grpc.NewServer(grpcServerOptions...),
		healthServer:       healthServer,
		shutdownDrainDelay: options.shutdownDrainDelay,
		pendingSet:         make(map[string]struct{}),
		publishedSet:       make(map[string]struct{}),
		registryClosed:     make(chan struct{}),
		forceStopSignal:    make(chan struct{}),
		shutdownDone:       make(chan struct{}),
	}

	// 注册状态变更回调
	if registry != nil {
		for _, cb := range options.statusChangeCallbacks {
			registry.OnStatusChange(cb)
		}
	}

	// 注册健康检查服务
	grpc_health_v1.RegisterHealthServer(s.grpcServer, healthServer)

	return s
}

func cloneRegisterMetadata(meta metadata.ServiceRegisterMetadata) metadata.ServiceRegisterMetadata {
	if meta.Tags != nil {
		meta.Tags = append([]string(nil), meta.Tags...)
	}
	if meta.Properties != nil {
		props := make(map[string]string, len(meta.Properties))
		for k, v := range meta.Properties {
			props[k] = v
		}
		meta.Properties = props
	}
	return meta
}

func (s *server) RegisterService(service metadata.ServiceRegister, grpcRegister interface{}) error {
	if err := s.Bind(service, grpcRegister); err != nil {
		return err
	}
	serviceMetadata := cloneRegisterMetadata(service.RegisterMetadata())

	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return nil
	}
	if s.serving {
		if _, exists := s.publishedSet[serviceMetadata.ServiceName]; exists {
			s.mu.Unlock()
			return nil
		}
		s.publishedSet[serviceMetadata.ServiceName] = struct{}{}
		s.mu.Unlock()

		if err := s.publishSingleService(serviceMetadata); err != nil {
			s.mu.Lock()
			delete(s.publishedSet, serviceMetadata.ServiceName)
			s.mu.Unlock()
			return err
		}
		s.mu.Lock()
		drainingNow := s.draining
		s.mu.Unlock()
		if drainingNow {
			_ = s.rollbackPublished([]metadata.ServiceRegisterMetadata{serviceMetadata})
		}
		return nil
	}
	if _, exists := s.pendingSet[serviceMetadata.ServiceName]; !exists {
		s.pendingSet[serviceMetadata.ServiceName] = struct{}{}
		s.pendingServices = append(s.pendingServices, serviceMetadata)
	}
	s.mu.Unlock()
	return nil
}

func (s *server) publishSingleService(meta metadata.ServiceRegisterMetadata) error {
	if s.healthServer != nil && meta.ServiceName != "" {
		s.healthServer.SetServingStatus(meta.ServiceName, grpc_health_v1.HealthCheckResponse_SERVING)
	}
	if s.registry != nil {
		if err := s.registry.Register(meta.ServiceName, meta); err != nil {
			if s.healthServer != nil && meta.ServiceName != "" {
				s.healthServer.SetServingStatus(meta.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
			}
			return err
		}
	}
	return nil
}

func (s *server) rollbackPublished(published []metadata.ServiceRegisterMetadata) error {
	var errs []error
	for i := len(published) - 1; i >= 0; i-- {
		meta := published[i]
		if s.healthServer != nil && meta.ServiceName != "" {
			s.healthServer.SetServingStatus(meta.ServiceName, grpc_health_v1.HealthCheckResponse_NOT_SERVING)
		}
		if s.registry != nil {
			if err := s.registry.Unregister(meta.ServiceName); err != nil {
				errs = append(errs, err)
			}
		}
		s.mu.Lock()
		delete(s.publishedSet, meta.ServiceName)
		s.mu.Unlock()
	}
	return errors.Join(errs...)
}

func (s *server) publishServices() error {
	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		return nil
	}
	s.serving = true
	pending := s.pendingServices
	s.pendingServices = nil
	clear(s.pendingSet)
	s.mu.Unlock()

	published := make([]metadata.ServiceRegisterMetadata, 0, len(pending))
	for _, meta := range pending {
		s.mu.Lock()
		if s.draining {
			s.mu.Unlock()
			_ = s.rollbackPublished(published)
			return nil
		}
		if _, exists := s.publishedSet[meta.ServiceName]; exists {
			s.mu.Unlock()
			continue
		}
		s.mu.Unlock()

		if err := s.publishSingleService(meta); err != nil {
			rollbackErr := s.rollbackPublished(published)
			s.mu.Lock()
			s.serving = false
			for _, m := range pending {
				if _, exists := s.pendingSet[m.ServiceName]; !exists {
					s.pendingSet[m.ServiceName] = struct{}{}
					s.pendingServices = append(s.pendingServices, m)
				}
			}
			s.mu.Unlock()
			if rollbackErr != nil {
				return errors.Join(err, rollbackErr)
			}
			return err
		}

		s.mu.Lock()
		drainingNow := s.draining
		if !drainingNow {
			s.publishedSet[meta.ServiceName] = struct{}{}
		}
		s.mu.Unlock()

		published = append(published, meta)
		if drainingNow {
			_ = s.rollbackPublished(published)
			return nil
		}
	}
	return nil
}

func (s *server) Bind(service any, grpcRegister any) error {
	fn := reflect.ValueOf(grpcRegister)
	if fn.Kind() != reflect.Func || fn.IsNil() {
		return fmt.Errorf("grpcRegister must be a function, got %T", grpcRegister)
	}

	fnType := fn.Type()
	if fnType.NumIn() != 2 {
		return fmt.Errorf("grpcRegister function must accept 2 parameters, got %d", fnType.NumIn())
	}

	grpcServerType := reflect.TypeOf(s.grpcServer)
	if !grpcServerType.AssignableTo(fnType.In(0)) {
		return fmt.Errorf("grpcRegister first parameter must be assignable from *grpc.Server, got %s", fnType.In(0))
	}

	serviceType := reflect.TypeOf(service)
	if serviceType == nil {
		return errors.New("grpc service is nil")
	}
	if !serviceType.AssignableTo(fnType.In(1)) {
		return fmt.Errorf("grpcRegister second parameter must be assignable from %s, got %s", serviceType, fnType.In(1))
	}

	fn.Call([]reflect.Value{reflect.ValueOf(s.grpcServer), reflect.ValueOf(service)})
	return nil
}

func (s *server) Serve() error {
	listen, err := net.Listen("tcp", s.serviceAddr)
	if err != nil {
		return err
	}

	return s.ServeListener(listen)
}

func (s *server) ServeListener(listen net.Listener) error {
	if listen == nil {
		return errors.New("rpc: nil listener")
	}
	if s.config.ServiceReflection {
		// 开启服务反射，生产环境建议关闭
		s.reflectionOnce.Do(func() { reflection.Register(s.grpcServer) })
	}
	if err := s.publishServices(); err != nil {
		if closeErr := listen.Close(); closeErr != nil {
			return errors.Join(err, closeErr)
		}
		return err
	}

	return s.grpcServer.Serve(listen)
}

// Deprecated: 请使用 [Server.Shutdown]，通过 context 控制停机期限。
func (s *server) Stop() error {
	return s.Shutdown(context.Background())
}

// Drain 调用 srv 的 [Drainer.Drain] 方法，支持 Server 与 LocalServer 实现。
func Drain(ctx context.Context, srv any) error {
	if srv == nil {
		return fmt.Errorf("rpc: nil server: %w", errors.ErrUnsupported)
	}
	if rv := reflect.ValueOf(srv); rv.Kind() == reflect.Ptr && rv.IsNil() {
		return fmt.Errorf("rpc: nil server: %w", errors.ErrUnsupported)
	}
	drainer, ok := srv.(Drainer)
	if !ok {
		return fmt.Errorf("rpc: server %T does not implement Drainer: %w", srv, errors.ErrUnsupported)
	}
	return drainer.Drain(ctx)
}

// Shutdown 调用 srv 的 [Server.Shutdown] 方法。
func Shutdown(ctx context.Context, srv Server) error {
	if srv == nil {
		return fmt.Errorf("rpc: nil server: %w", errors.ErrUnsupported)
	}
	return srv.Shutdown(ctx)
}

func (s *server) startDrain() {
	s.drainOnce.Do(func() {
		s.mu.Lock()
		s.draining = true
		s.mu.Unlock()

		if s.healthServer != nil {
			s.healthServer.Shutdown()
		}
		go func() {
			if s.registry != nil {
				s.registryErr = s.registry.Close()
			}
			s.drainedAt = time.Now()
			close(s.registryClosed)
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
	case <-s.registryClosed:
		return s.registryErr
	default:
	}
	select {
	case <-s.registryClosed:
		return s.registryErr
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *server) Shutdown(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.shutdownOnce.Do(func() {
		s.startDrain()
		go func() {
			forced := false
			select {
			case <-s.registryClosed:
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
			<-s.registryClosed
			close(s.shutdownDone)
		}()
	})

	select {
	case <-s.shutdownDone:
		return s.registryErr
	default:
	}
	select {
	case <-s.shutdownDone:
		return s.registryErr
	case <-ctx.Done():
		// grpc.WaitForHandlers(true) 可使原生 Stop 等待业务 handler，不能占用调用方的剩余时间。
		s.forceStopOnce.Do(func() {
			close(s.forceStopSignal)
			go s.grpcServer.Stop()
		})
		select {
		case <-s.registryClosed:
			return errors.Join(ctx.Err(), s.registryErr)
		default:
			return ctx.Err()
		}
	}
}

type serverOption struct {
	grpcServerOptions     []grpc.ServerOption
	withLimiter           bool
	rateLimiter           limiter.RateLimiter
	statusChangeCallbacks []naming.StatusChangeCallback
	sanitizeErrors        bool
	shutdownDrainDelay    time.Duration
}

type ServerOption func(s *serverOption)

// WithServerGrpcServerOption grpc服务配置
func WithServerGrpcServerOption(opts ...grpc.ServerOption) ServerOption {
	return func(s *serverOption) {
		s.grpcServerOptions = append(s.grpcServerOptions, opts...)
	}
}

// WithServerLimiter 服务端限流
func WithServerLimiter(rateLimiter limiter.RateLimiter) ServerOption {
	return func(s *serverOption) {
		s.withLimiter = true
		s.rateLimiter = rateLimiter
	}
}

// WithServerKeepalive grpc服务端心跳配置
func WithServerKeepalive(kep keepalive.EnforcementPolicy, kp keepalive.ServerParameters) ServerOption {
	return func(s *serverOption) {
		s.grpcServerOptions = append(
			s.grpcServerOptions,
			grpc.KeepaliveEnforcementPolicy(kep),
			grpc.KeepaliveParams(kp),
		)
	}
}

// WithServerOnStatusChange 注册服务状态变更回调
func WithServerOnStatusChange(callback naming.StatusChangeCallback) ServerOption {
	return func(s *serverOption) {
		s.statusChangeCallbacks = append(s.statusChangeCallbacks, callback)
	}
}

// WithServerTLS 设置服务端 TLS/mTLS 传输凭据。
func WithServerTLS(creds credentials.TransportCredentials) ServerOption {
	return func(s *serverOption) {
		if creds != nil {
			s.grpcServerOptions = append(s.grpcServerOptions, grpc.Creds(creds))
		}
	}
}

// WithServerLimits 设置服务端消息体积与并发流上限，防范大包与连接耗尽攻击。
// 非正数项将被忽略。
func WithServerLimits(maxRecvMsgSize, maxSendMsgSize int, maxConcurrentStreams uint32) ServerOption {
	return func(s *serverOption) {
		if maxRecvMsgSize > 0 {
			s.grpcServerOptions = append(s.grpcServerOptions, grpc.MaxRecvMsgSize(maxRecvMsgSize))
		}
		if maxSendMsgSize > 0 {
			s.grpcServerOptions = append(s.grpcServerOptions, grpc.MaxSendMsgSize(maxSendMsgSize))
		}
		if maxConcurrentStreams > 0 {
			s.grpcServerOptions = append(s.grpcServerOptions, grpc.MaxConcurrentStreams(maxConcurrentStreams))
		}
	}
}

// WithServerSanitizeErrors 开启后对未知内部错误对外返回通用文案，避免泄露底层细节。
func WithServerSanitizeErrors(sanitize bool) ServerOption {
	return func(s *serverOption) {
		s.sanitizeErrors = sanitize
	}
}

// WithServerShutdownDrainDelay 设置 Shutdown 标记健康检查 NOT_SERVING 与注销注册中心后，
// 调用 GracefulStop 前的排空等待时间，便于客户端与探针提前摘流。
func WithServerShutdownDrainDelay(delay time.Duration) ServerOption {
	return func(s *serverOption) {
		if delay > 0 {
			s.shutdownDrainDelay = delay
		}
	}
}
