package etcd

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"sync"
	"time"

	"github.com/goairix/rpc/metadata"
	"github.com/google/uuid"
	clientv3 "go.etcd.io/etcd/client/v3"
)

type registryClient interface {
	Grant(context.Context, int64) (*clientv3.LeaseGrantResponse, error)
	Put(
		context.Context,
		string,
		string,
		...clientv3.OpOption,
	) (*clientv3.PutResponse, error)
	KeepAlive(
		context.Context,
		clientv3.LeaseID,
	) (<-chan *clientv3.LeaseKeepAliveResponse, error)
	Revoke(
		context.Context,
		clientv3.LeaseID,
	) (*clientv3.LeaseRevokeResponse, error)
	Watch(context.Context, string, ...clientv3.OpOption) clientv3.WatchChan
	Get(
		context.Context,
		string,
		...clientv3.OpOption,
	) (*clientv3.GetResponse, error)
	Close() error
}

const (
	defaultServiceWeight   = 100
	leaseRetryInitialDelay = 100 * time.Millisecond
	leaseRetryMaxDelay     = 5 * time.Second
	statusChangeQueueSize  = 16
)

type serviceRegistryInstance struct {
	serviceName string
	serviceKey  string
	instanceID  string

	ctx           context.Context
	cancel        context.CancelFunc
	lifecycleWG   sync.WaitGroup
	statusChanges chan metadata.ServiceMetadata

	mu          sync.RWMutex
	metadata    metadata.ServiceMetadata
	leaseID     clientv3.LeaseID
	leaseCancel context.CancelFunc
}

func newServiceRegistryInstance(
	parent context.Context,
	namespace string,
	serviceAddress string,
	serviceName string,
	meta metadata.ServiceRegisterMetadata,
) *serviceRegistryInstance {
	ctx, cancel := context.WithCancel(parent)
	instanceID := uuid.New().String()
	weight := meta.Weight
	if weight <= 0 {
		weight = defaultServiceWeight
	}
	properties := make(map[string]string, len(meta.Properties))
	for key, value := range meta.Properties {
		properties[key] = value
	}
	serviceMetadata := metadata.ServiceMetadata{
		ServiceName:  serviceName,
		Version:      meta.Version,
		Address:      serviceAddress,
		Env:          meta.Env,
		Weight:       weight,
		Tags:         append([]string(nil), meta.Tags...),
		Status:       metadata.ServiceStatusUp,
		RegisterTime: time.Now().Unix(),
		InstanceID:   instanceID,
		Properties:   properties,
	}
	return &serviceRegistryInstance{
		serviceName: serviceName,
		serviceKey:  fmt.Sprintf("/%s/%s/%s", namespace, serviceName, instanceID),
		instanceID:  instanceID,
		ctx:         ctx,
		cancel:      cancel,
		statusChanges: make(
			chan metadata.ServiceMetadata,
			statusChangeQueueSize,
		),
		metadata: serviceMetadata,
	}
}

func (instance *serviceRegistryInstance) metadataBytes() ([]byte, error) {
	instance.mu.RLock()
	defer instance.mu.RUnlock()
	return json.Marshal(instance.metadata)
}

func cloneServiceMetadata(meta metadata.ServiceMetadata) metadata.ServiceMetadata {
	meta.Tags = append([]string(nil), meta.Tags...)
	if meta.Properties != nil {
		properties := make(map[string]string, len(meta.Properties))
		for key, value := range meta.Properties {
			properties[key] = value
		}
		meta.Properties = properties
	}
	return meta
}

func (instance *serviceRegistryInstance) currentLease() clientv3.LeaseID {
	instance.mu.RLock()
	defer instance.mu.RUnlock()
	return instance.leaseID
}

func (instance *serviceRegistryInstance) replaceLease(
	leaseID clientv3.LeaseID,
	cancel context.CancelFunc,
) {
	instance.mu.Lock()
	previousCancel := instance.leaseCancel
	instance.leaseID = leaseID
	instance.leaseCancel = cancel
	instance.mu.Unlock()
	if previousCancel != nil {
		previousCancel()
	}
}

func (registry *etcd) establishLease(
	instance *serviceRegistryInstance,
) (<-chan *clientv3.LeaseKeepAliveResponse, int64, error) {
	leaseCtx, leaseCancel := context.WithCancel(instance.ctx)
	operationCtx, operationCancel := context.WithTimeout(
		leaseCtx,
		registry.dialTimeout,
	)
	grant, err := registry.client.Grant(operationCtx, registry.lease)
	if err != nil {
		operationCancel()
		leaseCancel()
		return nil, 0, err
	}
	cleanup := func() {
		operationCancel()
		leaseCancel()
		ctx, cancel := context.WithTimeout(
			context.Background(),
			registry.dialTimeout,
		)
		defer cancel()
		_, _ = registry.client.Revoke(ctx, grant.ID)
	}

	value, err := instance.metadataBytes()
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	put, err := registry.client.Put(
		operationCtx,
		instance.serviceKey,
		string(value),
		clientv3.WithLease(grant.ID),
	)
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	operationCancel()
	keepAlive, err := registry.client.KeepAlive(leaseCtx, grant.ID)
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	if instance.ctx.Err() != nil {
		cleanup()
		return nil, 0, instance.ctx.Err()
	}
	instance.replaceLease(grant.ID, leaseCancel)
	return keepAlive, put.Header.Revision, nil
}

func (instance *serviceRegistryInstance) cancelCurrentLease() {
	instance.mu.RLock()
	cancel := instance.leaseCancel
	instance.mu.RUnlock()
	if cancel != nil {
		cancel()
	}
}

func (registry *etcd) startInstance(
	instance *serviceRegistryInstance,
	keepAlive <-chan *clientv3.LeaseKeepAliveResponse,
	revision int64,
) {
	instance.lifecycleWG.Add(2)
	go registry.dispatchStatusChanges(instance)
	go registry.maintainLease(instance, keepAlive)
	go func() {
		defer instance.lifecycleWG.Done()
		registry.watchServiceKey(instance.ctx, instance, revision+1)
	}()
}

func (registry *etcd) maintainLease(
	instance *serviceRegistryInstance,
	keepAlive <-chan *clientv3.LeaseKeepAliveResponse,
) {
	defer instance.lifecycleWG.Done()
	retryDelay := leaseRetryInitialDelay

	for {
		select {
		case <-instance.ctx.Done():
			return
		case _, ok := <-keepAlive:
			if ok {
				retryDelay = leaseRetryInitialDelay
				continue
			}
		}

		instance.cancelCurrentLease()
		log.Printf(
			"etcd service lease lost: service=%s instance=%s key=%s",
			instance.serviceName,
			instance.instanceID,
			instance.serviceKey,
		)

		for {
			timer := time.NewTimer(retryDelay)
			select {
			case <-instance.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			nextKeepAlive, _, err := registry.establishLease(instance)
			if err == nil {
				keepAlive = nextKeepAlive
				retryDelay = leaseRetryInitialDelay
				log.Printf(
					"restore etcd service lease successfully: service=%s instance=%s key=%s lease=%d",
					instance.serviceName,
					instance.instanceID,
					instance.serviceKey,
					instance.currentLease(),
				)
				break
			}
			if instance.ctx.Err() != nil {
				return
			}
			log.Printf(
				"restore etcd service lease failed: service=%s instance=%s key=%s error=%v retry=%s",
				instance.serviceName,
				instance.instanceID,
				instance.serviceKey,
				err,
				retryDelay,
			)
			retryDelay *= 2
			if retryDelay > leaseRetryMaxDelay {
				retryDelay = leaseRetryMaxDelay
			}
		}
	}
}

func (registry *etcd) stopInstance(
	instance *serviceRegistryInstance,
) error {
	instance.cancel()
	instance.lifecycleWG.Wait()
	leaseID := instance.currentLease()
	var revokeErr error
	if leaseID != 0 {
		ctx, cancel := context.WithTimeout(
			context.Background(),
			registry.dialTimeout,
		)
		_, revokeErr = registry.client.Revoke(ctx, leaseID)
		cancel()
	}
	return revokeErr
}
