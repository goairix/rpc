package etcd

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/config"
	"github.com/goairix/rpc/metadata"
	"github.com/goairix/rpc/naming"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

// etcd v3实现的注册中心
type etcd struct {
	serviceAddress string
	namespace      string
	lease          int64
	username       string
	password       string
	tlsConfig      *tls.Config
	dialTimeout    time.Duration
	client         registryClient
	services       sync.Map

	lifecycleMu sync.Mutex
	ctx         context.Context
	cancel      context.CancelFunc
	closed      bool
	closeOnce   sync.Once
	closeErr    error

	statusChangeCallbacks []naming.StatusChangeCallback
	callbackMu            sync.RWMutex
}

const (
	defaultLease     = 5      // 默认服务租约时长(秒)
	defaultTimeout   = 2      // 默认etcd连接超时时长(秒)
	defaultNamespace = "grpc" // 默认服务命名空间
)

// NewEtcdRegistry 创建etcd注册中心
func NewEtcdRegistry(conf *config.ServerConfig, opts ...RegistryOption) (naming.Registry, error) {
	if conf == nil || len(conf.EtcdConfig.Endpoints) == 0 {
		return nil, errors.New("etcd endpoints must not be empty")
	}
	etcdRegistry := &etcd{
		serviceAddress: conf.ServiceAddr,
		namespace:      defaultNamespace,
		lease:          defaultLease,
		dialTimeout:    defaultTimeout * time.Second,
	}
	if conf.EtcdConfig.Namespace != "" {
		etcdRegistry.namespace = normalizeNamespace(conf.EtcdConfig.Namespace)
	}
	if conf.EtcdConfig.DialTimeout > 0 {
		etcdRegistry.dialTimeout = time.Duration(conf.EtcdConfig.DialTimeout) * time.Second
	}

	for _, opt := range opts {
		if opt != nil {
			opt(etcdRegistry)
		}
	}
	etcdRegistry.namespace = normalizeNamespace(etcdRegistry.namespace)
	if etcdRegistry.lease <= 0 {
		etcdRegistry.lease = defaultLease
	}
	if etcdRegistry.dialTimeout <= 0 {
		etcdRegistry.dialTimeout = defaultTimeout * time.Second
	}

	var err error
	var cli *clientv3.Client

	etcdConfig := clientv3.Config{
		Endpoints:   conf.EtcdConfig.Endpoints,
		DialTimeout: etcdRegistry.dialTimeout,
	}
	if etcdRegistry.username != "" && etcdRegistry.password != "" {
		etcdConfig.Username = etcdRegistry.username
		etcdConfig.Password = etcdRegistry.password
	}
	if etcdRegistry.tlsConfig != nil {
		etcdConfig.TLS = etcdRegistry.tlsConfig
	}

	cli, err = clientv3.New(etcdConfig)
	if err != nil {
		return nil, fmt.Errorf("could not connect to etcd: %w", err)
	}
	etcdRegistry.client = cli

	if err = probeEtcdEndpoints(cli, etcdConfig.Endpoints, etcdRegistry.dialTimeout); err != nil {
		_ = cli.Close()
		return nil, fmt.Errorf("could not connect to etcd: %w", err)
	}

	etcdRegistry.ctx, etcdRegistry.cancel = context.WithCancel(context.Background())

	return etcdRegistry, nil
}

var (
	errRegistryClosed     = errors.New("etcd registry is closed")
	errInvalidServiceName = errors.New("etcd: invalid service name")
)

func validateServiceName(serviceName string) error {
	if strings.TrimSpace(serviceName) == "" ||
		serviceName != strings.TrimSpace(serviceName) ||
		strings.ContainsAny(serviceName, "/ \t\r\n") ||
		serviceName == "." || serviceName == ".." {
		return fmt.Errorf("%w: %q", errInvalidServiceName, serviceName)
	}
	return nil
}

// Register 注册服务
func (registry *etcd) Register(serviceName string, meta metadata.ServiceRegisterMetadata) error {
	if err := validateServiceName(serviceName); err != nil {
		return err
	}
	registry.lifecycleMu.Lock()
	defer registry.lifecycleMu.Unlock()

	if registry.closed {
		return errRegistryClosed
	}
	if _, exists := registry.services.Load(serviceName); exists {
		return nil
	}

	instance := newServiceRegistryInstance(
		registry.ctx,
		registry.namespace,
		registry.serviceAddress,
		serviceName,
		meta,
	)
	keepAlive, revision, err := registry.establishLease(instance)
	if err != nil {
		instance.cancel()
		return err
	}
	registry.services.Store(serviceName, instance)
	registry.startInstance(instance, keepAlive, revision)
	log.Printf(
		"register gRPC service: service=%s instance=%s key=%s lease=%d",
		instance.serviceName,
		instance.instanceID,
		instance.serviceKey,
		instance.currentLease(),
	)

	return nil
}

const (
	watchRetryInitialDelay = 100 * time.Millisecond
	watchRetryMaxDelay     = 5 * time.Second
)

type watchFactory func(
	context.Context,
	string,
	...clientv3.OpOption,
) clientv3.WatchChan

type getFactory func(
	context.Context,
	string,
	...clientv3.OpOption,
) (*clientv3.GetResponse, error)

type watchErrorExtractor func(clientv3.WatchResponse) error

func defaultWatchErrorExtractor(response clientv3.WatchResponse) error {
	return response.Err()
}

// watchServiceKey watches the service key for external changes and triggers status change callbacks.
func (registry *etcd) watchServiceKey(
	ctx context.Context,
	instance *serviceRegistryInstance,
	revision int64,
) {
	registry.watchServiceKeyWith(
		ctx,
		instance,
		revision,
		func(
			ctx context.Context,
			key string,
			opts ...clientv3.OpOption,
		) clientv3.WatchChan {
			return registry.client.Watch(ctx, key, opts...)
		},
		func(
			ctx context.Context,
			key string,
			opts ...clientv3.OpOption,
		) (*clientv3.GetResponse, error) {
			return registry.client.Get(ctx, key, opts...)
		},
	)
}

func (registry *etcd) watchServiceKeyWith(
	ctx context.Context,
	instance *serviceRegistryInstance,
	nextRevision int64,
	watch watchFactory,
	get getFactory,
) {
	registry.watchServiceKeyWithError(
		ctx,
		instance,
		nextRevision,
		watch,
		get,
		defaultWatchErrorExtractor,
	)
}

func (registry *etcd) watchServiceKeyWithError(
	ctx context.Context,
	instance *serviceRegistryInstance,
	nextRevision int64,
	watch watchFactory,
	get getFactory,
	extractErr watchErrorExtractor,
) {
	if extractErr == nil {
		extractErr = defaultWatchErrorExtractor
	}
	retryDelay := watchRetryInitialDelay

	for {
		select {
		case <-ctx.Done():
			return
		default:
		}

		watchCh := watch(
			ctx,
			instance.serviceKey,
			clientv3.WithRev(nextRevision),
		)
		restart := false
		restartImmediately := false
		needResync := false
		receivedValidResponse := false
		for !restart {
			select {
			case <-ctx.Done():
				return
			case response, ok := <-watchCh:
				if !ok {
					restart = true
					continue
				}
				if response.CompactRevision > 0 {
					log.Printf("watch service key compacted at revision %d", response.CompactRevision)
					var resynced bool
					nextRevision, resynced = registry.resyncServiceKey(
						ctx,
						instance,
						get,
					)
					if !resynced {
						return
					}
					receivedValidResponse = true
					restart = true
					restartImmediately = true
					continue
				}
				if response.Canceled {
					if ctx.Err() != nil {
						return
					}
					watchErr := extractErr(response)
					if !isRetriableWatchError(watchErr) {
						log.Printf("watch service key canceled permanently: %v", watchErr)
						return
					}
					log.Printf("watch service key canceled with retriable error, retrying: %v", watchErr)
					restart = true
					needResync = true
					continue
				}
				receivedValidResponse = true
				registry.handleWatchEvents(instance, response.Events)
				if response.Header.Revision >= nextRevision {
					nextRevision = response.Header.Revision + 1
				}
			}
		}

		if receivedValidResponse {
			retryDelay = watchRetryInitialDelay
		}
		if restartImmediately {
			continue
		}

		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		retryDelay = nextWatchRetryDelay(retryDelay)

		if needResync && get != nil {
			var resynced bool
			nextRevision, resynced = registry.resyncServiceKey(
				ctx,
				instance,
				get,
			)
			if !resynced {
				return
			}
		}
	}
}

func nextWatchRetryDelay(current time.Duration) time.Duration {
	next := current * 2
	if next > watchRetryMaxDelay {
		return watchRetryMaxDelay
	}
	return next
}

func (registry *etcd) resyncServiceKey(
	ctx context.Context,
	instance *serviceRegistryInstance,
	get getFactory,
) (int64, bool) {
	if get == nil {
		log.Printf("watch service key cannot resync without a getter")
		return 0, false
	}

	retryDelay := watchRetryInitialDelay
	for {
		response, err := get(ctx, instance.serviceKey)
		if err == nil && response.Header != nil {
			events := make([]*clientv3.Event, 0, len(response.Kvs))
			for _, kv := range response.Kvs {
				events = append(events, &clientv3.Event{
					Type: mvccpb.PUT,
					Kv:   kv,
				})
			}
			registry.handleWatchEvents(instance, events)
			return response.Header.Revision + 1, true
		}
		if err != nil {
			if !isRetriableWatchError(err) {
				log.Printf("watch service key resync permanent error: %v", err)
				return 0, false
			}
			log.Printf("watch service key resync error: %v", err)
		} else {
			log.Printf("watch service key resync returned no revision")
		}

		timer := time.NewTimer(retryDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return 0, false
		case <-timer.C:
		}
		retryDelay = nextWatchRetryDelay(retryDelay)
	}
}

func (registry *etcd) handleWatchEvents(
	instance *serviceRegistryInstance,
	events []*clientv3.Event,
) {
	for _, event := range events {
		if event.Type != mvccpb.PUT {
			continue
		}
		var newMeta metadata.ServiceMetadata
		if err := newMeta.Unmarshal(event.Kv.Value); err != nil {
			log.Printf("watch self key unmarshal error: %v", err)
			continue
		}

		instance.mu.Lock()
		newMeta.InstanceID = instance.metadata.InstanceID
		newMeta.RegisterTime = instance.metadata.RegisterTime
		newMeta.ServiceName = instance.metadata.ServiceName
		newMeta.Address = instance.metadata.Address
		instance.metadata = cloneServiceMetadata(newMeta)
		instance.mu.Unlock()
		select {
		case <-instance.ctx.Done():
			return
		case instance.statusChanges <- newMeta:
		}
	}
}

func (registry *etcd) dispatchStatusChanges(
	instance *serviceRegistryInstance,
) {
	for {
		select {
		case <-instance.ctx.Done():
			return
		default:
		}

		select {
		case <-instance.ctx.Done():
			return
		case newMeta := <-instance.statusChanges:
			registry.notifyStatusChange(newMeta)
		}
	}
}

// OnStatusChange 注册状态变更回调。
// 回调应尽快返回，不应永久阻塞。
func (registry *etcd) OnStatusChange(callback naming.StatusChangeCallback) {
	registry.callbackMu.Lock()
	defer registry.callbackMu.Unlock()
	registry.statusChangeCallbacks = append(registry.statusChangeCallbacks, callback)
}

// notifyStatusChange 通知所有回调
func (registry *etcd) notifyStatusChange(newMeta metadata.ServiceMetadata) {
	registry.callbackMu.RLock()
	callbacks := append(
		[]naming.StatusChangeCallback(nil),
		registry.statusChangeCallbacks...,
	)
	registry.callbackMu.RUnlock()

	for _, callback := range callbacks {
		if callback != nil {
			callback(cloneServiceMetadata(newMeta))
		}
	}
}

// Unregister 注销服务
func (registry *etcd) Unregister(serviceName string) error {
	registry.lifecycleMu.Lock()
	value, ok := registry.services.LoadAndDelete(serviceName)
	if !ok {
		registry.lifecycleMu.Unlock()
		return nil
	}
	instance := value.(*serviceRegistryInstance)
	err := registry.stopInstance(instance)
	registry.lifecycleMu.Unlock()
	log.Printf(
		"unregister gRPC service: service=%s instance=%s key=%s",
		serviceName,
		instance.instanceID,
		instance.serviceKey,
	)
	return err
}

// Close 关闭etcd注册中心服务
func (registry *etcd) Close() error {
	registry.closeOnce.Do(func() {
		registry.lifecycleMu.Lock()
		registry.closed = true
		var instances []*serviceRegistryInstance
		registry.services.Range(func(name, value any) bool {
			instances = append(
				instances,
				value.(*serviceRegistryInstance),
			)
			registry.services.Delete(name)
			return true
		})
		registry.lifecycleMu.Unlock()

		registry.cancel()
		var closeErrors []error
		for _, instance := range instances {
			if err := registry.stopInstance(instance); err != nil {
				closeErrors = append(closeErrors, err)
			}
		}
		if err := registry.client.Close(); err != nil {
			closeErrors = append(closeErrors, err)
		}
		registry.closeErr = errors.Join(closeErrors...)
	})
	return registry.closeErr
}

// RegistryOption etcd registry option.
type RegistryOption func(v3 *etcd)

// WithRegistryNamespace 设置命名空间
func WithRegistryNamespace(namespace string) RegistryOption {
	return func(v3 *etcd) {
		v3.namespace = namespace
	}
}

// WithRegistryLease 设置etcd服务key租约时长(秒)
// 默认为5秒
func WithRegistryLease(lease int64) RegistryOption {
	return func(v3 *etcd) {
		v3.lease = lease
	}
}

// WithRegistryEtcdDialTimeout 设置etcd连接超时时长
func WithRegistryEtcdDialTimeout(t time.Duration) RegistryOption {
	return func(v3 *etcd) {
		v3.dialTimeout = t
	}
}

// WithRegistryEtcdAuth 设置etcd认证信息
func WithRegistryEtcdAuth(username, password string) RegistryOption {
	return func(v3 *etcd) {
		v3.username = username
		v3.password = password
	}
}

// WithRegistryEtcdTLS 设置etcd的tls证书
func WithRegistryEtcdTLS(t *tls.Config) RegistryOption {
	return func(v3 *etcd) {
		v3.tlsConfig = t
	}
}
