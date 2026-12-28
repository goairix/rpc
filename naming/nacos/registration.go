package nacos

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

const (
	metaKeyVersion      = "rpc_version"
	metaKeyEnv          = "rpc_env"
	metaKeyTags         = "rpc_tags"
	metaKeyRegisterTime = "rpc_register_time"
)

type nacosRegistration struct {
	backend *Backend
	regKey  string
	ip      string
	port    uint64

	mu           sync.RWMutex
	updateMu     sync.Mutex
	deregistered bool
	instance     naming.Instance
	stopOnce     sync.Once
	stopErr      error
}

// Register 向 Nacos 注册临时服务实例（SDK 内部维持 gRPC 心跳保活；同 serviceName 单飞幂等）。
func (b *Backend) Register(ctx context.Context, inst naming.Instance, _ ...naming.RegisterOption) (naming.Registration, error) {
	if err := naming.ValidateServiceName(inst.ServiceName); err != nil {
		return nil, err
	}
	ip, port, err := splitAddress(inst.Address)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var call *inflightReg
	for {
		b.mu.Lock()
		if b.closed {
			b.mu.Unlock()
			return nil, ErrBackendClosed
		}
		if existing, ok := b.registrations[inst.ServiceName]; ok {
			b.mu.Unlock()
			return existing, nil
		}
		if pending, ok := b.inFlightReg[inst.ServiceName]; ok {
			b.mu.Unlock()
			select {
			case <-pending.done:
				if pending.err != nil {
					return nil, pending.err
				}
				return pending.reg, nil
			case <-ctx.Done():
				return nil, ctx.Err()
			case <-b.ctx.Done():
				return nil, ErrBackendClosed
			}
		}
		call = &inflightReg{done: make(chan struct{})}
		b.inFlightReg[inst.ServiceName] = call
		b.mu.Unlock()
		break
	}

	finishInFlight := func(r *nacosRegistration, err error) {
		call.reg, call.err = r, err
		b.mu.Lock()
		if b.inFlightReg[inst.ServiceName] == call {
			delete(b.inFlightReg, inst.ServiceName)
		}
		b.mu.Unlock()
		close(call.done)
	}

	normalized := inst.Clone()
	if normalized.ID == "" {
		normalized.ID = fmt.Sprintf("%s#%d#%s#%s", ip, port, b.clusterName, normalized.ServiceName)
	}
	if normalized.Weight <= 0 {
		normalized.Weight = naming.DefaultWeight
	}
	if normalized.Status == "" {
		normalized.Status = naming.StatusUp
	}
	if normalized.RegisterTime == 0 {
		normalized.RegisterTime = time.Now().Unix()
	}

	param := buildRegisterParam(normalized, ip, port, b.groupName, b.clusterName)
	// 网络注册在锁外执行，避免阻塞 Close/Watch
	ok, err := b.client.RegisterInstance(param)
	if err != nil {
		regErr := fmt.Errorf("nacos: register %s: %w", normalized.ServiceName, err)
		finishInFlight(nil, regErr)
		return nil, regErr
	}
	if !ok {
		regErr := fmt.Errorf("nacos: register %s rejected", normalized.ServiceName)
		finishInFlight(nil, regErr)
		return nil, regErr
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_, _ = b.client.DeregisterInstance(vo.DeregisterInstanceParam{
			Ip:          ip,
			Port:        port,
			ServiceName: normalized.ServiceName,
			GroupName:   b.groupName,
			Cluster:     b.clusterName,
			Ephemeral:   true,
		})
		finishInFlight(nil, ErrBackendClosed)
		return nil, ErrBackendClosed
	}

	reg := &nacosRegistration{
		backend:  b,
		regKey:   normalized.ServiceName,
		ip:       ip,
		port:     port,
		instance: normalized,
	}
	b.registrations[normalized.ServiceName] = reg
	b.mu.Unlock()
	finishInFlight(reg, nil)
	return reg, nil
}

func (r *nacosRegistration) Instance() naming.Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.instance.Clone()
}

func (r *nacosRegistration) Update(_ context.Context, updated naming.Instance) error {
	r.updateMu.Lock()
	defer r.updateMu.Unlock()

	r.mu.RLock()
	if r.deregistered {
		r.mu.RUnlock()
		return ErrBackendClosed
	}
	next := updated.Clone()
	next.ID = r.instance.ID
	next.ServiceName = r.instance.ServiceName
	next.Address = r.instance.Address
	next.RegisterTime = r.instance.RegisterTime
	if next.Weight <= 0 {
		next.Weight = naming.DefaultWeight
	}
	if next.Status == "" {
		next.Status = r.instance.Status
	}
	r.mu.RUnlock()

	param := buildRegisterParam(next, r.ip, r.port, r.backend.groupName, r.backend.clusterName)
	ok, err := r.backend.client.RegisterInstance(param)
	if err != nil {
		return fmt.Errorf("nacos: update %s: %w", next.ServiceName, err)
	}
	if !ok {
		return fmt.Errorf("nacos: update %s rejected", next.ServiceName)
	}

	r.mu.Lock()
	if r.deregistered {
		r.mu.Unlock()
		return ErrBackendClosed
	}
	r.instance = next
	r.mu.Unlock()
	return nil
}

func (r *nacosRegistration) Deregister(_ context.Context) error {
	r.backend.mu.Lock()
	if cur, ok := r.backend.registrations[r.regKey]; ok && cur == r {
		delete(r.backend.registrations, r.regKey)
	}
	r.backend.mu.Unlock()
	return r.deregisterInternal()
}

func (r *nacosRegistration) deregisterInternal() error {
	r.stopOnce.Do(func() {
		r.mu.Lock()
		r.deregistered = true
		r.mu.Unlock()
		_, err := r.backend.client.DeregisterInstance(vo.DeregisterInstanceParam{
			Ip:          r.ip,
			Port:        r.port,
			ServiceName: r.regKey,
			GroupName:   r.backend.groupName,
			Cluster:     r.backend.clusterName,
			Ephemeral:   true,
		})
		if err != nil {
			r.stopErr = fmt.Errorf("nacos: deregister %s: %w", r.regKey, err)
		}
	})
	return r.stopErr
}

func buildRegisterParam(inst naming.Instance, ip string, port uint64, groupName, clusterName string) vo.RegisterInstanceParam {
	meta := make(map[string]string, len(inst.Metadata)+4)
	maps.Copy(meta, inst.Metadata)
	// 先清除保留键，防止外部 Metadata 伪造顶层版本/环境/标签/注册时间
	delete(meta, metaKeyVersion)
	delete(meta, metaKeyEnv)
	delete(meta, metaKeyTags)
	delete(meta, metaKeyRegisterTime)
	if inst.Version != "" {
		meta[metaKeyVersion] = inst.Version
	}
	if inst.Env != "" {
		meta[metaKeyEnv] = inst.Env
	}
	if len(inst.Tags) > 0 {
		meta[metaKeyTags] = strings.Join(inst.Tags, ",")
	}
	if inst.RegisterTime > 0 {
		meta[metaKeyRegisterTime] = strconv.FormatInt(inst.RegisterTime, 10)
	}
	enabled := inst.Status == naming.StatusUp
	return vo.RegisterInstanceParam{
		Ip:          ip,
		Port:        port,
		ServiceName: inst.ServiceName,
		GroupName:   groupName,
		ClusterName: clusterName,
		Weight:      float64(inst.Weight),
		Enable:      enabled,
		Healthy:     enabled,
		Ephemeral:   true,
		Metadata:    meta,
	}
}

func splitAddress(addr string) (string, uint64, error) {
	if addr == "" {
		return "", 0, errors.New("nacos: instance address must not be empty")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("nacos: invalid address %q: %w", addr, err)
	}
	if strings.TrimSpace(host) == "" {
		return "", 0, fmt.Errorf("nacos: empty host in address %q", addr)
	}
	port, err := strconv.ParseUint(portStr, 10, 16)
	if err != nil || port == 0 {
		return "", 0, fmt.Errorf("nacos: invalid port in address %q", addr)
	}
	return host, port, nil
}
