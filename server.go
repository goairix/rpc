package rpc

import (
	"net"
	"reflect"

	"github.com/dysodeng/rpc/config"
	rpcError "github.com/dysodeng/rpc/errors"
	"github.com/dysodeng/rpc/health"
	"github.com/dysodeng/rpc/limiter"
	"github.com/dysodeng/rpc/logger"
	"github.com/dysodeng/rpc/metadata"
	"github.com/dysodeng/rpc/middleware"
	"github.com/dysodeng/rpc/naming"
	"github.com/pkg/errors"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/reflection"
)

// Server grpc服务
type Server interface {
	RegisterService(serviceMetadata metadata.ServiceRegister, grpcRegister interface{}) error
	Serve() error
	Stop() error
}

type server struct {
	serviceAddr string
	registry    naming.Registry
	grpcServer  *grpc.Server
	config      *config.ServerConfig
}

func NewServer(conf *config.ServerConfig, registry naming.Registry, opts ...ServerOption) Server {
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
	for _, cb := range options.statusChangeCallbacks {
		registry.OnStatusChange(cb)
	}

	// 注册健康检查服务
	grpc_health_v1.RegisterHealthServer(s.grpcServer, &health.Server{})

	return s
}

func (s *server) RegisterService(service metadata.ServiceRegister, grpcRegister interface{}) error {
	// grpc 服务注册
	fn := reflect.ValueOf(grpcRegister)
	if fn.Kind() != reflect.Func {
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
	if !serviceType.AssignableTo(fnType.In(1)) {
		return errors.Errorf("grpcRegister second parameter must be assignable from %s, got %s", serviceType, fnType.In(1))
	}

	fn.Call([]reflect.Value{reflect.ValueOf(s.grpcServer), reflect.ValueOf(service)})

	serviceMetadata := service.RegisterMetadata()

	return s.registry.Register(serviceMetadata.ServiceName, serviceMetadata)
}

func (s *server) Serve() error {
	listen, err := net.Listen("tcp", s.serviceAddr)
	if err != nil {
		return err
	}

	if s.config.ServiceReflection {
		// 开启服务反射，生产环境建议关闭
		reflection.Register(s.grpcServer)
	}

	err = s.grpcServer.Serve(listen)
	if err != nil {
		return err
	}

	return nil
}

func (s *server) Stop() error {
	err := s.registry.Close()
	if err != nil {
		return err
	}
	s.grpcServer.GracefulStop()
	return nil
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
