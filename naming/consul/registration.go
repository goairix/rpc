package consul

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"strconv"
	"strings"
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

	ctx          context.Context
	cancel       context.CancelFunc
	wg           sync.WaitGroup
	mu           sync.RWMutex
	updateMu     sync.Mutex
	deregistered bool
	instance     naming.Instance
	stopOnce     sync.Once
	stopErr      error
}

// validateInstanceID 严格校验 Consul ServiceID，防止经由 Agent HTTP URL 路径发生路径穿越。
func validateInstanceID(id string) error {
	if len(id) > 255 {
		return errors.New("consul: instance ID too long")
	}
	if id == "." || id == ".." {
		return errors.New("consul: invalid instance ID")
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-' || c == ':' || c == '@'
		if !ok {
			return errors.New("consul: invalid character in instance ID")
		}
	}
	return nil
}

// Register 向 Consul Agent 注册服务实例并启动 TTL 心跳续期（同 serviceName 单飞幂等）。
func (b *Backend) Register(ctx context.Context, inst naming.Instance, _ ...naming.RegisterOption) (naming.Registration, error) {
	if err := naming.ValidateServiceName(inst.ServiceName); err != nil {
		return nil, err
	}
	if inst.ID != "" {
		if err := validateInstanceID(inst.ID); err != nil {
			return nil, err
		}
	}
	host, port, err := splitAddress(inst.Address)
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

	finishInFlight := func(r *consulRegistration, err error) {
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

	// 合并调用方 ctx、backend 生命周期与 dialTimeout，确保注册不会无限期阻塞。
	opCtx, opCancel := context.WithTimeout(ctx, b.dialTimeout)
	stopParent := context.AfterFunc(b.ctx, opCancel)
	err = b.client.Agent().ServiceRegisterOpts(agentReg, api.ServiceRegisterOpts{}.WithContext(opCtx))
	stopParent()
	opCancel()
	if err != nil {
		regErr := fmt.Errorf("consul: register %s: %w", normalized.ServiceName, err)
		finishInFlight(nil, regErr)
		return nil, regErr
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		deregCtx, deregCancel := context.WithTimeout(context.Background(), b.dialTimeout)
		_ = b.client.Agent().ServiceDeregisterOpts(normalized.ID, (&api.QueryOptions{}).WithContext(deregCtx))
		deregCancel()
		finishInFlight(nil, ErrBackendClosed)
		return nil, ErrBackendClosed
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
	finishInFlight(reg, nil)

	return reg, nil
}

func (r *consulRegistration) Instance() naming.Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.instance.Clone()
}

func (r *consulRegistration) Update(ctx context.Context, updated naming.Instance) error {
	r.updateMu.Lock()
	defer r.updateMu.Unlock()

	r.mu.RLock()
	if r.deregistered || r.ctx.Err() != nil {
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

	host, port, err := splitAddress(next.Address)
	if err != nil {
		return err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	opCtx, opCancel := context.WithTimeout(ctx, r.backend.dialTimeout)
	stopParent := context.AfterFunc(r.ctx, opCancel)
	agentReg := buildAgentRegistration(next, host, port, r.checkID, r.backend.ttl, r.backend.deregisterCriticalAfter)
	err = r.backend.client.Agent().ServiceRegisterOpts(agentReg, api.ServiceRegisterOpts{}.WithContext(opCtx))
	stopParent()
	opCancel()
	if err != nil {
		return fmt.Errorf("consul: update %s: %w", next.ServiceName, err)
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

func (r *consulRegistration) Deregister(ctx context.Context) error {
	r.backend.mu.Lock()
	if cur, ok := r.backend.registrations[r.regKey]; ok && cur == r {
		delete(r.backend.registrations, r.regKey)
	}
	r.backend.mu.Unlock()
	return r.deregisterInternal(ctx)
}

func (r *consulRegistration) deregisterInternal(ctx context.Context) error {
	r.stopOnce.Do(func() {
		r.mu.Lock()
		r.deregistered = true
		id := r.instance.ID
		r.mu.Unlock()

		r.cancel()
		r.wg.Wait()

		deregCtx := ctx
		if deregCtx == nil || deregCtx.Err() != nil {
			var cancel context.CancelFunc
			deregCtx, cancel = context.WithTimeout(context.Background(), r.backend.dialTimeout)
			defer cancel()
		}
		if err := r.backend.client.Agent().ServiceDeregisterOpts(id, (&api.QueryOptions{}).WithContext(deregCtx)); err != nil {
			r.stopErr = fmt.Errorf("consul: deregister %s: %w", id, err)
		}
	})
	return r.stopErr
}

func (r *consulRegistration) heartbeatLoop() {
	defer r.wg.Done()
	interval := max(r.backend.ttl/2, 20*time.Millisecond)
	hbTimeout := min(r.backend.dialTimeout, r.backend.ttl)
	if hbTimeout < 50*time.Millisecond {
		hbTimeout = 50 * time.Millisecond
	}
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
			hbCtx, hbCancel := context.WithTimeout(r.ctx, hbTimeout)
			err := r.backend.client.Agent().UpdateTTLOpts(r.checkID, "heartbeat", checkStatus, (&api.QueryOptions{}).WithContext(hbCtx))
			hbCancel()
			if err != nil && r.ctx.Err() == nil {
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
	// 先清除保留键，防止外部 Metadata 伪造顶层版本/环境/权重/注册时间字段
	delete(meta, metaKeyVersion)
	delete(meta, metaKeyEnv)
	delete(meta, metaKeyWeight)
	delete(meta, metaKeyRegisterTime)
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
	if strings.TrimSpace(host) == "" {
		return "", 0, fmt.Errorf("consul: empty host in address %q", addr)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port <= 0 || port > 65535 {
		return "", 0, fmt.Errorf("consul: invalid port in address %q", addr)
	}
	return host, port, nil
}
