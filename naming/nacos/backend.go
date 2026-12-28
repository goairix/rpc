// Package nacos 提供基于 Nacos v2 的服务注册（临时实例心跳）与发现（Subscribe 推送）子模块。
package nacos

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/nacos-group/nacos-sdk-go/v2/clients"
	"github.com/nacos-group/nacos-sdk-go/v2/common/constant"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

const (
	defaultGroupName   = "DEFAULT_GROUP"
	defaultClusterName = "DEFAULT"
	defaultTimeout     = 5 * time.Second
)

// ErrBackendClosed 当向已关闭的 Nacos Backend 发起操作时返回。
var ErrBackendClosed = errors.New("nacos naming backend is closed")

// ServerAddr 描述单个 Nacos 服务端节点。
type ServerAddr struct {
	Host        string
	Port        uint64
	Scheme      string
	ContextPath string
}

// Config 配置 Nacos v2 注册与发现后端。
type Config struct {
	Servers     []ServerAddr
	NamespaceID string
	GroupName   string
	ClusterName string
	Username    string
	Password    string
	AccessKey   string
	SecretKey   string
	Timeout     time.Duration
	// LogDir / CacheDir 留空时自动创建独立临时目录并在 Close 时清理，避免污染工作目录。
	LogDir   string
	CacheDir string
	LogLevel string
	Logger   *slog.Logger
}

type namingClient interface {
	RegisterInstance(param vo.RegisterInstanceParam) (bool, error)
	DeregisterInstance(param vo.DeregisterInstanceParam) (bool, error)
	SelectInstances(param vo.SelectInstancesParam) ([]model.Instance, error)
	Subscribe(param *vo.SubscribeParam) error
	Unsubscribe(param *vo.SubscribeParam) error
	CloseClient()
}

// Backend 同时实现 naming.Registrar 与 naming.Discovery。
type Backend struct {
	client      namingClient
	groupName   string
	clusterName string
	logger      *slog.Logger
	tempDir     string

	ctx    context.Context
	cancel context.CancelFunc

	mu            sync.Mutex
	closed        bool
	registrations map[string]*nacosRegistration
	inFlightReg   map[string]*inflightReg
	watchers      map[*nacosWatcher]struct{}
	closeOnce     sync.Once
	closeErr      error
}

type inflightReg struct {
	done chan struct{}
	reg  *nacosRegistration
	err  error
}

var (
	_ naming.Registrar = (*Backend)(nil)
	_ naming.Discovery = (*Backend)(nil)
)

// New 创建 Nacos v2 后端；配置非法或初始化失败立即返回错误。
func New(cfg Config) (*Backend, error) {
	if len(cfg.Servers) == 0 {
		return nil, errors.New("nacos: servers must not be empty")
	}

	serverConfigs := make([]constant.ServerConfig, 0, len(cfg.Servers))
	for _, s := range cfg.Servers {
		if strings.TrimSpace(s.Host) == "" || s.Port == 0 || s.Port > 65535 {
			return nil, fmt.Errorf("nacos: invalid server address %q:%d", s.Host, s.Port)
		}
		scheme := strings.ToLower(strings.TrimSpace(s.Scheme))
		if scheme == "" {
			scheme = "http"
		} else if scheme != "http" && scheme != "https" {
			return nil, fmt.Errorf("nacos: unsupported server scheme %q", s.Scheme)
		}
		sc := constant.ServerConfig{
			IpAddr:      s.Host,
			Port:        s.Port,
			Scheme:      scheme,
			ContextPath: s.ContextPath,
		}
		if sc.ContextPath == "" {
			sc.ContextPath = "/nacos"
		}
		serverConfigs = append(serverConfigs, sc)
	}

	var tempDir string
	logDir, cacheDir := cfg.LogDir, cfg.CacheDir
	if logDir == "" || cacheDir == "" {
		dir, err := os.MkdirTemp("", "goairix-nacos-*")
		if err != nil {
			return nil, fmt.Errorf("nacos: create temp dir: %w", err)
		}
		tempDir = dir
		if logDir == "" {
			logDir = filepath.Join(dir, "log")
		}
		if cacheDir == "" {
			cacheDir = filepath.Join(dir, "cache")
		}
	}

	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = defaultTimeout
	}
	timeoutMs := max(uint64(timeout.Milliseconds()), 100)
	logLevel := cfg.LogLevel
	if logLevel == "" {
		logLevel = "warn"
	}

	clientConfig := constant.ClientConfig{
		NamespaceId:          cfg.NamespaceID,
		TimeoutMs:            timeoutMs,
		NotLoadCacheAtStart:  true,
		UpdateCacheWhenEmpty: true,
		LogDir:               logDir,
		CacheDir:             cacheDir,
		LogLevel:             logLevel,
		Username:             cfg.Username,
		Password:             cfg.Password,
		AccessKey:            cfg.AccessKey,
		SecretKey:            cfg.SecretKey,
	}

	cli, err := clients.NewNamingClient(vo.NacosClientParam{
		ClientConfig:  &clientConfig,
		ServerConfigs: serverConfigs,
	})
	if err != nil {
		if tempDir != "" {
			_ = os.RemoveAll(tempDir)
		}
		return nil, fmt.Errorf("nacos: create naming client: %w", err)
	}

	b := newWithClient(cli, cfg.GroupName, cfg.ClusterName, cfg.Logger)
	b.tempDir = tempDir
	return b, nil
}

func newWithClient(cli namingClient, groupName, clusterName string, logger *slog.Logger) *Backend {
	if groupName == "" {
		groupName = defaultGroupName
	}
	if clusterName == "" {
		clusterName = defaultClusterName
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Backend{
		client:        cli,
		groupName:     groupName,
		clusterName:   clusterName,
		logger:        logger,
		ctx:           ctx,
		cancel:        cancel,
		registrations: make(map[string]*nacosRegistration),
		inFlightReg:   make(map[string]*inflightReg),
		watchers:      make(map[*nacosWatcher]struct{}),
	}
}

// Close 幂等取消所有订阅、注销所有活跃服务实例并释放 Nacos 客户端与临时目录。
func (b *Backend) Close() error {
	b.closeOnce.Do(func() {
		b.mu.Lock()
		b.closed = true
		regs := make([]*nacosRegistration, 0, len(b.registrations))
		for k, r := range b.registrations {
			regs = append(regs, r)
			delete(b.registrations, k)
		}
		ws := make([]*nacosWatcher, 0, len(b.watchers))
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
			go func(reg *nacosRegistration) {
				defer wg.Done()
				if err := reg.deregisterInternal(); err != nil {
					errMu.Lock()
					errs = append(errs, err)
					errMu.Unlock()
				}
			}(r)
		}
		wg.Wait()
		if b.client != nil {
			b.client.CloseClient()
		}
		if b.tempDir != "" {
			if err := os.RemoveAll(b.tempDir); err != nil {
				errs = append(errs, err)
			}
		}
		b.closeErr = errors.Join(errs...)
	})
	return b.closeErr
}
