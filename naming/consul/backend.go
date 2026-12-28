// Package consul 提供基于 HashiCorp Consul 的服务注册（TTL 心跳）与发现（Blocking Query）子模块。
package consul

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/hashicorp/consul/api"
)

const (
	defaultTTL         = 10 * time.Second
	defaultWaitTime    = 30 * time.Second
	defaultDialTimeout = 3 * time.Second
)

// ErrBackendClosed 当向已关闭的 Consul Backend 发起操作时返回。
var ErrBackendClosed = errors.New("consul naming backend is closed")

// Config 配置 Consul 注册与发现后端。
type Config struct {
	Address                 string
	Scheme                  string
	Datacenter              string
	Token                   string
	Namespace               string
	TLS                     *tls.Config
	TTL                     time.Duration
	DeregisterCriticalAfter time.Duration
	WaitTime                time.Duration
	DialTimeout             time.Duration
	// PassingOnly 为 true 时仅发现健康检查通过的实例（默认 true；显式设 IncludeUnhealthy 为 true 可关闭）。
	IncludeUnhealthy bool
	// SkipProbe 跳过构造时的连通性探测。
	SkipProbe bool
	Logger    *slog.Logger
}

// Backend 同时实现 naming.Registrar 与 naming.Discovery。
type Backend struct {
	client                  *api.Client
	transport               *http.Transport
	ttl                     time.Duration
	deregisterCriticalAfter time.Duration
	waitTime                time.Duration
	dialTimeout             time.Duration
	passingOnly             bool
	logger                  *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	mu            sync.Mutex
	closed        bool
	registrations map[string]*consulRegistration
	inFlightReg   map[string]*inflightReg
	watchers      map[*consulWatcher]struct{}
	closeOnce     sync.Once
	closeErr      error
}

type inflightReg struct {
	done chan struct{}
	reg  *consulRegistration
	err  error
}

var (
	_ naming.Registrar = (*Backend)(nil)
	_ naming.Discovery = (*Backend)(nil)
)

// New 创建 Consul 后端；配置非法或探测失败时立即返回错误。
func New(cfg Config) (*Backend, error) {
	if cfg.Address == "" {
		return nil, errors.New("consul: address must not be empty")
	}

	apiCfg := api.DefaultConfig()
	apiCfg.Address = cfg.Address
	if cfg.Scheme != "" {
		apiCfg.Scheme = cfg.Scheme
	}
	if cfg.Datacenter != "" {
		apiCfg.Datacenter = cfg.Datacenter
	}
	if cfg.Token != "" {
		apiCfg.Token = cfg.Token
	}
	if cfg.Namespace != "" {
		apiCfg.Namespace = cfg.Namespace
	}
	dialTimeout := cfg.DialTimeout
	if dialTimeout <= 0 {
		dialTimeout = defaultDialTimeout
	}

	var transport *http.Transport
	if apiCfg.Transport != nil {
		transport = apiCfg.Transport.Clone()
	} else {
		transport = &http.Transport{}
	}
	transport.DialContext = (&net.Dialer{Timeout: dialTimeout}).DialContext
	if cfg.TLS != nil {
		transport.TLSClientConfig = cfg.TLS.Clone()
		if cfg.Scheme == "" {
			apiCfg.Scheme = "https"
		}
	}
	apiCfg.Transport = transport

	cli, err := api.NewClient(apiCfg)
	if err != nil {
		return nil, fmt.Errorf("consul: create client: %w", err)
	}

	ttl := cfg.TTL
	if ttl <= 0 {
		ttl = defaultTTL
	}
	deregAfter := cfg.DeregisterCriticalAfter
	if deregAfter <= 0 {
		deregAfter = ttl * 3
	}
	waitTime := cfg.WaitTime
	if waitTime <= 0 {
		waitTime = defaultWaitTime
	}

	if !cfg.SkipProbe {
		probeCtx, probeCancel := context.WithTimeout(context.Background(), dialTimeout)
		_, err := cli.Status().LeaderWithQueryOptions((&api.QueryOptions{}).WithContext(probeCtx))
		probeCancel()
		if err != nil {
			transport.CloseIdleConnections()
			return nil, fmt.Errorf("consul: probe agent: %w", err)
		}
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Backend{
		client:                  cli,
		transport:               transport,
		ttl:                     ttl,
		deregisterCriticalAfter: deregAfter,
		waitTime:                waitTime,
		dialTimeout:             dialTimeout,
		passingOnly:             !cfg.IncludeUnhealthy,
		logger:                  cfg.Logger,
		ctx:                     ctx,
		cancel:                  cancel,
		registrations:           make(map[string]*consulRegistration),
		inFlightReg:             make(map[string]*inflightReg),
		watchers:                make(map[*consulWatcher]struct{}),
	}, nil
}

// Close 幂等停止所有 Watcher、注销所有活跃服务实例并释放空闲 HTTP 连接。
func (b *Backend) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		regs := make([]*consulRegistration, 0, len(b.registrations))
		for k, r := range b.registrations {
			regs = append(regs, r)
			delete(b.registrations, k)
		}
		ws := make([]*consulWatcher, 0, len(b.watchers))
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
			go func(reg *consulRegistration) {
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
		if b.transport != nil {
			b.transport.CloseIdleConnections()
		}
		b.closeErr = errors.Join(errs...)
	})
	return b.closeErr
}
