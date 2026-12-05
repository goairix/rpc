package rpc

import (
	"context"
	stderrors "errors"
	"net"
	"reflect"
	"sync"

	"github.com/pkg/errors"
	"google.golang.org/grpc"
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

// LocalServer 绑定本地业务服务，由调用方提供监听器。
type LocalServer interface {
	Bind(service any, grpcRegister any) error
	ServeListener(net.Listener) error
	Shutdown(context.Context) error
}

type server struct {
	serviceAddr    string
	registry       naming.Registry
	grpcServer     *grpc.Server
	config         *config.ServerConfig
	reflectionOnce sync.Once

	shutdownOnce   sync.Once
	forceStopOnce  sync.Once
	shutdownDone   chan struct{}
	registryClosed chan struct{}
	registryErr    error // 关闭 registryClosed 后可读。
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
	options := &serverOption{}
	for _, opt := range opts {
		opt(options)
	}

	// 添加默认中间件
	chain := []middleware.UnaryServerInterceptor{
		middleware.Recovery(),
		middleware.Logging(logger.Logger()),
		middleware.Metrics(),
		middleware.UnaryServerInterceptor(rpcError.ErrorHandlingInterceptor()), // 添加错误处理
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
	}

	options.grpcServerOptions = append(options.grpcServerOptions,
		grpc.UnaryInterceptor(middleware.Chain(chain...)),
		grpc.StreamInterceptor(middleware.StreamChain(streamChain...)),
	)

	s := &server{
		serviceAddr: conf.ServiceAddr,
		registry:    registry,
		config:      conf,
		grpcServer:  grpc.NewServer(options.grpcServerOptions...),
	}

	// 注册状态变更回调
	if registry != nil {
		for _, cb := range options.statusChangeCallbacks {
			registry.OnStatusChange(cb)
		}
	}

	// 注册健康检查服务
	grpc_health_v1.RegisterHealthServer(s.grpcServer, &health.Server{})

	return s
}

func (s *server) RegisterService(service metadata.ServiceRegister, grpcRegister interface{}) error {
	if err := s.Bind(service, grpcRegister); err != nil {
		return err
	}
	serviceMetadata := service.RegisterMetadata()
	return s.registry.Register(serviceMetadata.ServiceName, serviceMetadata)
}

func (s *server) Bind(service any, grpcRegister any) error {
	fn := reflect.ValueOf(grpcRegister)
	if fn.Kind() != reflect.Func || fn.IsNil() {
		return errors.Errorf("grpcRegister must be a function, got %T", grpcRegister)
	}

	fnType := fn.Type()
	if fnType.NumIn() != 2 {
		return errors.Errorf("grpcRegister function must accept 2 parameters, got %d", fnType.NumIn())
	}

	grpcServerType := reflect.TypeOf(s.grpcServer)
	if !grpcServerType.AssignableTo(fnType.In(0)) {
		return errors.Errorf("grpcRegister first parameter must be assignable from *grpc.Server, got %s", fnType.In(0))
	}

	serviceType := reflect.TypeOf(service)
	if serviceType == nil {
		return errors.New("grpc service is nil")
	}
	if !serviceType.AssignableTo(fnType.In(1)) {
		return errors.Errorf("grpcRegister second parameter must be assignable from %s, got %s", serviceType, fnType.In(1))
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
	if s.config.ServiceReflection {
		// 开启服务反射，生产环境建议关闭
		s.reflectionOnce.Do(func() { reflection.Register(s.grpcServer) })
	}

	return s.grpcServer.Serve(listen)
}

// Deprecated: 请使用 [Server.Shutdown]，通过 context 控制停机期限。
func (s *server) Stop() error {
	return s.Shutdown(context.Background())
}

// Shutdown 调用 srv 的 [Server.Shutdown] 方法。
func Shutdown(ctx context.Context, srv Server) error {
	if srv == nil {
		return errors.Wrap(stderrors.ErrUnsupported, "rpc: nil server")
	}
	return srv.Shutdown(ctx)
}

func (s *server) Shutdown(ctx context.Context) error {
	s.shutdownOnce.Do(func() {
		s.registryClosed = make(chan struct{})
		s.shutdownDone = make(chan struct{})
		go func() {
			if s.registry != nil {
				s.registryErr = s.registry.Close()
			}
			close(s.registryClosed)
		}()
		go func() {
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
		s.forceStopOnce.Do(func() { go s.grpcServer.Stop() })
		select {
		case <-s.registryClosed:
			return stderrors.Join(ctx.Err(), s.registryErr)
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
