package consul

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/google/uuid"
	"github.com/hashicorp/consul/api"
)

const (
	metaKeyVersion      = "rpc_version"
	metaKeyEnv          = "rpc_env"
	metaKeyWeight       = "rpc_weight"
	metaKeyRegisterTime = "rpc_register_time"
)

type consulRegistration struct {
	backend *Backend
	regKey  string
	checkID string

	ctx      context.Context
	cancel   context.CancelFunc
	wg       sync.WaitGroup
	mu       sync.RWMutex
	instance naming.Instance
	stopOnce sync.Once
	stopErr  error
}

// Register 向 Consul Agent 注册服务实例并启动 TTL 心跳续期。
func (b *Backend) Register(_ context.Context, inst naming.Instance, _ ...naming.RegisterOption) (naming.Registration, error) {
	if err := naming.ValidateServiceName(inst.ServiceName); err != nil {
		return nil, err
	}
	host, port, err := splitAddress(inst.Address)
	if err != nil {
		return nil, err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrBackendClosed
	}
	if existing, ok := b.registrations[inst.ServiceName]; ok {
		b.mu.Unlock()
		return existing, nil
	}
	b.mu.Unlock()

	normalized := inst.Clone()
	if normalized.ID == "" {
		normalized.ID = fmt.Sprintf("%s-%s", normalized.ServiceName, uuid.NewString())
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

	checkID := "service:" + normalized.ID
	agentReg := buildAgentRegistration(normalized, host, port, checkID, b.ttl, b.deregisterCriticalAfter)
	// 网络注册在锁外执行，避免阻塞 Close/Watch
	if err := b.client.Agent().ServiceRegister(agentReg); err != nil {
		return nil, fmt.Errorf("consul: register %s: %w", normalized.ServiceName, err)
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = b.client.Agent().ServiceDeregister(normalized.ID)
		return nil, ErrBackendClosed
	}
	if existing, ok := b.registrations[normalized.ServiceName]; ok {
		b.mu.Unlock()
		_ = b.client.Agent().ServiceDeregister(normalized.ID)
		return existing, nil
	}

	rctx, rcancel := context.WithCancel(b.ctx)
	reg := &consulRegistration{
		backend:  b,
		regKey:   normalized.ServiceName,
		checkID:  checkID,
		ctx:      rctx,
		cancel:   rcancel,
		instance: normalized,
	}
	b.registrations[normalized.ServiceName] = reg
	reg.wg.Add(1)
	go reg.heartbeatLoop()
	b.mu.Unlock()

	return reg, nil
}

func (r *consulRegistration) Instance() naming.Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.instance.Clone()
}

func (r *consulRegistration) Update(_ context.Context, updated naming.Instance) error {
	r.mu.Lock()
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
	r.instance = next
	r.mu.Unlock()

	host, port, err := splitAddress(next.Address)
	if err != nil {
		return err
	}
	agentReg := buildAgentRegistration(next, host, port, r.checkID, r.backend.ttl, r.backend.deregisterCriticalAfter)
	if err := r.backend.client.Agent().ServiceRegister(agentReg); err != nil {
		return fmt.Errorf("consul: update %s: %w", next.ServiceName, err)
	}
	return nil
}

func (r *consulRegistration) Deregister(ctx context.Context) error {
	r.backend.mu.Lock()
	if cur, ok := r.backend.registrations[r.regKey]; ok && cur == r {
		delete(r.backend.registrations, r.regKey)
	}
	r.backend.mu.Unlock()
	return r.deregisterInternal(ctx)
}

func (r *consulRegistration) deregisterInternal(_ context.Context) error {
	r.stopOnce.Do(func() {
		r.cancel()
		r.wg.Wait()
		r.mu.RLock()
		id := r.instance.ID
		r.mu.RUnlock()
		if err := r.backend.client.Agent().ServiceDeregister(id); err != nil {
			r.stopErr = fmt.Errorf("consul: deregister %s: %w", id, err)
		}
	})
	return r.stopErr
}

func (r *consulRegistration) heartbeatLoop() {
	defer r.wg.Done()
	interval := max(r.backend.ttl/2, 20*time.Millisecond)
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
			r.mu.RLock()
			status := r.instance.Status
			r.mu.RUnlock()
			checkStatus := api.HealthPassing
			if status != naming.StatusUp {
				checkStatus = api.HealthCritical
			}
			if err := r.backend.client.Agent().UpdateTTL(r.checkID, "heartbeat", checkStatus); err != nil {
				if r.backend.logger != nil {
					r.backend.logger.Warn("consul ttl update failed",
						slog.String("service", r.regKey),
						slog.String("check_id", r.checkID),
						slog.String("error", err.Error()),
					)
				}
			}
		}
	}
}

func buildAgentRegistration(
	inst naming.Instance,
	host string,
	port int,
	checkID string,
	ttl, deregAfter time.Duration,
) *api.AgentServiceRegistration {
	meta := make(map[string]string, len(inst.Metadata)+4)
	maps.Copy(meta, inst.Metadata)
	if inst.Version != "" {
		meta[metaKeyVersion] = inst.Version
	}
	if inst.Env != "" {
		meta[metaKeyEnv] = inst.Env
	}
	meta[metaKeyWeight] = strconv.Itoa(inst.Weight)
	if inst.RegisterTime > 0 {
		meta[metaKeyRegisterTime] = strconv.FormatInt(inst.RegisterTime, 10)
	}

	checkStatus := api.HealthPassing
	if inst.Status != naming.StatusUp {
		checkStatus = api.HealthCritical
	}

	return &api.AgentServiceRegistration{
		ID:      inst.ID,
		Name:    inst.ServiceName,
		Address: host,
		Port:    port,
		Tags:    append([]string(nil), inst.Tags...),
		Meta:    meta,
		Weights: &api.AgentWeights{Passing: inst.Weight, Warning: 1},
		Check: &api.AgentServiceCheck{
			CheckID:                        checkID,
			TTL:                            ttl.String(),
			Status:                         checkStatus,
			DeregisterCriticalServiceAfter: deregAfter.String(),
		},
	}
}

func splitAddress(addr string) (string, int, error) {
	if addr == "" {
		return "", 0, errors.New("consul: instance address must not be empty")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		return "", 0, fmt.Errorf("consul: invalid address %q: %w", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, fmt.Errorf("consul: invalid port in address %q", addr)
	}
	return host, port, nil
}
