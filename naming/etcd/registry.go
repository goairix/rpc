package etcd

import (
	"context"
	"crypto/tls"
	stderrors "errors"
	"log"
	"sync"
	"time"

	"github.com/dysodeng/rpc/config"
	"github.com/dysodeng/rpc/metadata"
	"github.com/dysodeng/rpc/naming"
	pkgerrors "github.com/pkg/errors"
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
	stopCh         chan struct{} // 用于通知健康检查goroutine退出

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
	etcdRegistry := &etcd{
		serviceAddress: conf.ServiceAddr,
		namespace:      defaultNamespace,
		lease:          defaultLease,
		dialTimeout:    defaultTimeout * time.Second,
	}
	if conf.EtcdConfig.Namespace != "" {
		etcdRegistry.namespace = conf.EtcdConfig.Namespace
	}

	for _, opt := range opts {
		opt(etcdRegistry)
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
		return nil, pkgerrors.Wrap(err, "could not connect to etcd")
	}
	etcdRegistry.client = cli

	timeoutCtx, cancel := context.WithTimeout(context.Background(), etcdRegistry.dialTimeout)
	defer cancel()
	_, err = cli.Status(timeoutCtx, etcdConfig.Endpoints[0])
	if err != nil {
		_ = cli.Close()
		return nil, pkgerrors.Wrap(err, "could not connect to etcd")
	}

	etcdRegistry.stopCh = make(chan struct{})
	etcdRegistry.ctx, etcdRegistry.cancel = context.WithCancel(context.Background())

	// etcd健康检查与服务端断连重试机制
	go func() {
		checkHealth := func() error {
			ctx, chCancel := context.WithTimeout(context.Background(), 1*time.Second)
			defer chCancel()

			_, chErr := etcdRegistry.client.Status(ctx, etcdConfig.Endpoints[0])
			return chErr
		}

		// 每5秒检查一次etcd服务状态
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		for {
			select {
			case <-etcdRegistry.stopCh:
				return
			case <-ticker.C:
				if chErr := checkHealth(); chErr != nil {
					log.Println("etcd health check failed.")
					// 尝试重连etcd
					newCli, connErr := clientv3.New(etcdConfig)
					if connErr != nil {
						log.Println("could not reconnect to etcd.", connErr)
						continue
					}
					connCtx, connCancel := context.WithTimeout(context.Background(), etcdRegistry.dialTimeout)
					_, connErr = newCli.Status(connCtx, etcdConfig.Endpoints[0])
					connCancel()
					if connErr != nil {
						_ = newCli.Close()
						log.Println("could not connect to etcd.", connErr)
						continue
					}

					log.Println("reconnect to etcd successfully.")

					// 重新注册服务
					etcdRegistry.client = newCli
					etcdRegistry.services.Range(func(key, value any) bool {
						instance := value.(*serviceRegistryInstance)
						_ = etcdRegistry.Register(key.(string), instance.registerMeta)
						return true
					})
				}
			}
		}
	}()

	return etcdRegistry, nil
}

var errRegistryClosed = stderrors.New("etcd registry is closed")

// Register 注册服务
func (registry *etcd) Register(serviceName string, meta metadata.ServiceRegisterMetadata) error {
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
			return registry.client.Watch(ctx, instance.serviceKey, opts...)
		},
		func(
			ctx context.Context,
			key string,
			opts ...clientv3.OpOption,
		) (*clientv3.GetResponse, error) {
			return registry.client.Get(ctx, instance.serviceKey, opts...)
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
		receivedResponse := false
		for !restart {
			select {
			case <-ctx.Done():
				return
			case response, ok := <-watchCh:
				if !ok {
					restart = true
					continue
				}
				receivedResponse = true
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
					restart = true
					restartImmediately = true
					continue
				}
				if response.Canceled {
					log.Printf("watch service key canceled: %v", response.Err())
					return
				}
				registry.handleWatchEvents(instance, response.Events)
				if response.Header.Revision >= nextRevision {
					nextRevision = response.Header.Revision + 1
				}
			}
		}

		if receivedResponse {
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
		instance.metadata = newMeta
		instance.mu.Unlock()
		registry.notifyStatusChange(newMeta)
	}
}

// OnStatusChange 注册状态变更回调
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
			callback(newMeta)
		}
	}
}

// Unregister 注销服务
func (registry *etcd) Unregister(serviceName string) error {
	value, ok := registry.services.Load(serviceName)
	if ok {
		instance := value.(*serviceRegistryInstance)
		// 撤销租约
		if _, err := registry.client.Revoke(
			context.Background(),
			instance.currentLease(),
		); err != nil {
			return err
		}
	}
	log.Printf("unregister gRPC service: %s", serviceName)
	return nil
}

// Close 关闭etcd注册中心服务
func (registry *etcd) Close() error {
	// 停止健康检查goroutine
	if registry.stopCh != nil {
		close(registry.stopCh)
	}
	// 注销所有服务
	registry.services.Range(func(key, value any) bool {
		_ = registry.Unregister(key.(string))
		return true
	})
	return registry.client.Close()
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
