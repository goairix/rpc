package etcd

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/dysodeng/rpc/config"

	clientv3 "go.etcd.io/etcd/client/v3"
	grpcResolver "google.golang.org/grpc/resolver"
)

// Builder grpc etcd服务发现
// implements grpc resolver.Builder
type Builder struct {
	namespace          string           // 命名空间
	kv                 *clientv3.Client // etcd客户端连接
	dialTimeout        time.Duration    // etcd连接超时时间
	resolveNowFreqTime time.Duration    // 定时 ResolveNow 间隔时长
	initErr            error
	closeOnce          sync.Once
	closeErr           error
}

const (
	defaultResolveNowFreq = time.Hour * 2 // 强制 ResolveNow 默认间隔时长2小时
)

// NewEtcdBuilder new etcd Builder
func NewEtcdBuilder(conf *config.EtcdConfig, opts ...BuilderOption) *Builder {
	builder := &Builder{
		namespace:          defaultNamespace,
		resolveNowFreqTime: defaultResolveNowFreq,
		dialTimeout:        defaultTimeout * time.Second,
	}
	if conf.Namespace != "" {
		builder.namespace = conf.Namespace
	}

	for _, opt := range opts {
		opt(builder)
	}

	etcdConfig := clientv3.Config{
		Endpoints:   conf.Endpoints,
		DialTimeout: builder.dialTimeout,
	}

	client, err := clientv3.New(etcdConfig)
	if err != nil {
		builder.initErr = fmt.Errorf("create etcd resolver client: %w", err)
		grpcResolver.Register(builder)
		return builder
	}
	timeoutCtx, cancel := context.WithTimeout(
		context.Background(),
		etcdConfig.DialTimeout,
	)
	_, err = client.Status(timeoutCtx, etcdConfig.Endpoints[0])
	cancel()
	if err != nil {
		_ = client.Close()
		builder.initErr = fmt.Errorf("check etcd resolver endpoint: %w", err)
		grpcResolver.Register(builder)
		return builder
	}
	builder.kv = client

	grpcResolver.Register(builder)

	return builder
}

// Build creates a new resolver for the given target.
func (d *Builder) Build(target grpcResolver.Target, cc grpcResolver.ClientConn, opts grpcResolver.BuildOptions) (grpcResolver.Resolver, error) {
	if d.initErr != nil {
		return nil, d.initErr
	}
	if d.kv == nil {
		return nil, fmt.Errorf("etcd resolver client is not initialized")
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &resolver{
		kv:        d.kv,
		target:    target,
		cc:        cc,
		namespace: d.namespace,
		stopCh:    make(chan struct{}, 1),
		rn:        make(chan struct{}, 1),
		t:         time.NewTicker(d.resolveNowFreqTime),
		cancel:    cancel,
		watchDone: make(chan struct{}),
	}

	go func() {
		defer close(r.watchDone)
		r.watch(ctx)
	}()

	return r, nil
}

// Scheme returns the scheme supported by this resolver.
func (d *Builder) Scheme() string {
	return "etcd"
}

// Close releases the etcd client owned by the builder.
// Call it only after all resolvers built from this builder have been closed.
func (d *Builder) Close() error {
	d.closeOnce.Do(func() {
		if d.kv != nil {
			d.closeErr = d.kv.Close()
		}
	})
	return d.closeErr
}

// BuilderOption builder option
type BuilderOption func(builder *Builder)

// WithBuilderNamespace 设置命名空间
func WithBuilderNamespace(namespace string) BuilderOption {
	return func(builder *Builder) {
		builder.namespace = namespace
	}
}

// WithBuilderResolveNowTime 设置强制 ResolveNow 间隔时长
func WithBuilderResolveNowTime(t time.Duration) BuilderOption {
	return func(builder *Builder) {
		builder.resolveNowFreqTime = t
	}
}
