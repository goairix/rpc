// Package etcd 提供基于 etcd v3 的服务注册与发现子模块实现。
package etcd

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	defaultNamespace = "grpc"
	defaultDialTime  = 2 * time.Second
	defaultLeaseTTL  = 5 * time.Second
)

// ErrBackendClosed 当对已关闭的 etcd Backend 发起注册或发现操作时返回。
var ErrBackendClosed = errors.New("etcd naming backend is closed")

// Config 配置 etcd 注册与发现后端。
type Config struct {
	Endpoints   []string
	Namespace   string
	DialTimeout time.Duration
	LeaseTTL    time.Duration
	Username    string
	Password    string
	TLS         *tls.Config
	Logger      *slog.Logger
}

type etcdClient interface {
	Grant(context.Context, int64) (*clientv3.LeaseGrantResponse, error)
	Put(context.Context, string, string, ...clientv3.OpOption) (*clientv3.PutResponse, error)
	KeepAlive(context.Context, clientv3.LeaseID) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Revoke(context.Context, clientv3.LeaseID) (*clientv3.LeaseRevokeResponse, error)
	Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	Get(context.Context, string, ...clientv3.OpOption) (*clientv3.GetResponse, error)
	Close() error
}

// Backend 同时实现 naming.Registrar 与 naming.Discovery，生命周期内复用单一 etcd client。
type Backend struct {
	namespace   string
	leaseSec    int64
	dialTimeout time.Duration
	logger      *slog.Logger
	client      etcdClient

	ctx    context.Context
	cancel context.CancelFunc

	mu            sync.Mutex
	closed        bool
	registrations map[string]*registration
	inFlightReg   map[string]*inflightReg
	watchers      map[*etcdWatcher]struct{}
	closeOnce     sync.Once
	closeErr      error
}

type inflightReg struct {
	done chan struct{}
	reg  *registration
	err  error
}

var (
	_ naming.Registrar = (*Backend)(nil)
	_ naming.Discovery = (*Backend)(nil)
)

func normalizeNamespace(ns string) string {
	ns = strings.Trim(strings.TrimSpace(ns), "/")
	if ns == "" {
		return defaultNamespace
	}
	return ns
}

func probeEndpoints(client *clientv3.Client, endpoints []string, timeout time.Duration) error {
	var lastErr error
	for _, ep := range endpoints {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		_, err := client.Status(ctx, ep)
		cancel()
		if err == nil {
			return nil
		}
		lastErr = err
	}
	if lastErr == nil {
		return errors.New("etcd endpoints must not be empty")
	}
	return lastErr
}

// New 创建并探活 etcd 后端；构造失败立即返回错误。
func New(cfg Config) (*Backend, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("etcd: endpoints must not be empty")
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTime
	}
	leaseTTL := cfg.LeaseTTL
	if leaseTTL <= 0 {
		leaseTTL = defaultLeaseTTL
	}
	leaseSec := max(int64(leaseTTL/time.Second), 1)

	v3Cfg := clientv3.Config{
		Endpoints:   cfg.Endpoints,
		DialTimeout: dialTimeout,
	}
	if (cfg.Username != "") != (cfg.Password != "") {
		return nil, errors.New("etcd: username and password must both be set or both be empty")
	}
	if cfg.Username != "" {
		v3Cfg.Username = cfg.Username
		v3Cfg.Password = cfg.Password
	}
	if cfg.TLS != nil {
		v3Cfg.TLS = cfg.TLS.Clone()
	}

	cli, err := clientv3.New(v3Cfg)
	if err != nil {
		return nil, fmt.Errorf("etcd: create client: %w", err)
	}
	if err := probeEndpoints(cli, v3Cfg.Endpoints, dialTimeout); err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("etcd: probe endpoints: %w", err)
	}

	return newWithClient(cli, normalizeNamespace(cfg.Namespace), leaseSec, dialTimeout, cfg.Logger), nil
}

func newWithClient(cli etcdClient, namespace string, leaseSec int64, dialTimeout time.Duration, logger *slog.Logger) *Backend {
	ctx, cancel := context.WithCancel(context.Background())
	return &Backend{
		namespace:     normalizeNamespace(namespace),
		leaseSec:      max(leaseSec, 1),
		dialTimeout:   dialTimeout,
		logger:        logger,
		client:        cli,
		ctx:           ctx,
		cancel:        cancel,
		registrations: make(map[string]*registration),
		inFlightReg:   make(map[string]*inflightReg),
		watchers:      make(map[*etcdWatcher]struct{}),
	}
}

func (b *Backend) servicePrefix(serviceName string) string {
	return fmt.Sprintf("/%s/%s/", b.namespace, serviceName)
}

func (b *Backend) instanceKey(serviceName, instanceID string) string {
	return fmt.Sprintf("/%s/%s/%s", b.namespace, serviceName, instanceID)
}

func (b *Backend) logWarn(msg string, attrs ...slog.Attr) {
	if b.logger != nil {
		b.logger.LogAttrs(context.Background(), slog.LevelWarn, msg, attrs...)
	}
}

func (b *Backend) logInfo(msg string, attrs ...slog.Attr) {
	if b.logger != nil {
		b.logger.LogAttrs(context.Background(), slog.LevelInfo, msg, attrs...)
	}
}

// Close 幂等关闭所有活跃注册与监听，并释放底层 etcd client。
func (b *Backend) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		regs := make([]*registration, 0, len(b.registrations))
		for k, r := range b.registrations {
			regs = append(regs, r)
			delete(b.registrations, k)
		}
		ws := make([]*etcdWatcher, 0, len(b.watchers))
		for w := range b.watchers {
			ws = append(ws, w)
			delete(b.watchers, w)
		}
		b.mu.Unlock()

		b.cancel()
		var (
			errMu sync.Mutex
			errs  []error
			wg    sync.WaitGroup
		)
		for _, w := range ws {
			if err := w.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		for _, r := range regs {
			wg.Add(1)
			go func(reg *registration) {
				defer wg.Done()
				ctx, cancel := context.WithTimeout(context.Background(), b.dialTimeout)
				err := reg.deregisterInternal(ctx)
				cancel()
				if err != nil {
					errMu.Lock()
					errs = append(errs, err)
					errMu.Unlock()
				}
			}(r)
		}
		wg.Wait()
		if b.client != nil {
			if err := b.client.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		b.closeErr = errors.Join(errs...)
	})
	return b.closeErr
}
