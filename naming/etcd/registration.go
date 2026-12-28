package etcd

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	"github.com/google/uuid"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	leaseRetryInitialDelay = 100 * time.Millisecond
	leaseRetryMaxDelay     = 5 * time.Second
	watchRetryInitialDelay = 100 * time.Millisecond
	watchRetryMaxDelay     = 5 * time.Second
	statusChangeQueueSize  = 16
)

type registration struct {
	backend           *Backend
	serviceKey        string
	regKey            string // Backend 内部幂等键（同 serviceName 幂等）
	watchErrExtractor func(clientv3.WatchResponse) error

	ctx           context.Context
	cancel        context.CancelFunc
	lifecycleWG   sync.WaitGroup
	statusChanges chan naming.Instance
	onChange      func(naming.Instance)

	mu           sync.RWMutex
	updateMu     sync.Mutex
	deregistered bool
	instance     naming.Instance
	leaseID      clientv3.LeaseID
	leaseCancel  context.CancelFunc
	stopOnce     sync.Once
	stopErr      error
}

func validateInstanceID(id string) error {
	if len(id) > 255 {
		return errors.New("etcd: instance ID too long")
	}
	if id == "." || id == ".." {
		return errors.New("etcd: invalid instance ID")
	}
	for i := 0; i < len(id); i++ {
		c := id[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
			c == '.' || c == '_' || c == '-' || c == ':' || c == '@'
		if !ok {
			return errors.New("etcd: invalid character in instance ID")
		}
	}
	return nil
}

// Register 发布服务实例并维护租约续期与自身 key watch。
// 同一 Backend 生命周期内对相同 serviceName 的重复/并发调用具备幂等性（单飞去重）。
func (b *Backend) Register(ctx context.Context, inst naming.Instance, opts ...naming.RegisterOption) (naming.Registration, error) {
	if err := naming.ValidateServiceName(inst.ServiceName); err != nil {
		return nil, err
	}
	if inst.Address == "" {
		return nil, errors.New("etcd: instance address must not be empty")
	}
	if inst.ID != "" {
		if err := validateInstanceID(inst.ID); err != nil {
			return nil, err
		}
	}
	if ctx == nil {
		ctx = context.Background()
	}

	var ropts naming.RegisterOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&ropts)
		}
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

	finishInFlight := func(r *registration, err error) {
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
		normalized.ID = uuid.NewString()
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
	if normalized.Metadata == nil {
		normalized.Metadata = make(map[string]string)
	}

	rctx, rcancel := context.WithCancel(b.ctx)
	var statusCh chan naming.Instance
	if ropts.OnChange != nil {
		statusCh = make(chan naming.Instance, statusChangeQueueSize)
	}
	reg := &registration{
		backend:       b,
		serviceKey:    b.instanceKey(normalized.ServiceName, normalized.ID),
		regKey:        normalized.ServiceName,
		ctx:           rctx,
		cancel:        rcancel,
		statusChanges: statusCh,
		onChange:      ropts.OnChange,
		instance:      normalized,
	}

	// 网络操作在锁外执行，避免慢注册阻塞 Close/Deregister/Watch。
	keepAlive, revision, err := reg.establishLease(ctx)
	if err != nil {
		rcancel()
		finishInFlight(nil, err)
		return nil, err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		_ = reg.deregisterInternal(nil)
		finishInFlight(nil, ErrBackendClosed)
		return nil, ErrBackendClosed
	}
	b.registrations[normalized.ServiceName] = reg
	reg.start(keepAlive, revision)
	b.mu.Unlock()
	finishInFlight(reg, nil)

	b.logInfo("etcd service registered",
		slog.String("service", normalized.ServiceName),
		slog.String("instance", normalized.ID),
		slog.String("key", reg.serviceKey),
		slog.Int64("lease", int64(reg.currentLease())),
	)
	return reg, nil
}

func (r *registration) Instance() naming.Instance {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.instance.Clone()
}

func (r *registration) Update(ctx context.Context, updated naming.Instance) error {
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
	leaseID := r.leaseID
	r.mu.RUnlock()

	payload, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if leaseID != 0 {
		if ctx == nil {
			ctx = context.Background()
		}
		opCtx, cancel := context.WithTimeout(ctx, r.backend.dialTimeout)
		defer cancel()
		if _, err := r.backend.client.Put(opCtx, r.serviceKey, string(payload), clientv3.WithLease(leaseID)); err != nil {
			return err
		}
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

func (r *registration) Deregister(ctx context.Context) error {
	r.backend.mu.Lock()
	if cur, ok := r.backend.registrations[r.regKey]; ok && cur == r {
		delete(r.backend.registrations, r.regKey)
	}
	r.backend.mu.Unlock()
	return r.deregisterInternal(ctx)
}

func (r *registration) deregisterInternal(ctx context.Context) error {
	r.stopOnce.Do(func() {
		r.mu.Lock()
		r.deregistered = true
		r.mu.Unlock()
		r.cancel()
		r.lifecycleWG.Wait()
		leaseID := r.currentLease()
		if leaseID != 0 {
			revokeCtx := ctx
			if revokeCtx == nil || revokeCtx.Err() != nil {
				var cancel context.CancelFunc
				revokeCtx, cancel = context.WithTimeout(context.Background(), r.backend.dialTimeout)
				defer cancel()
			}
			_, r.stopErr = r.backend.client.Revoke(revokeCtx, leaseID)
			r.replaceLease(0, nil)
		}
		r.backend.logInfo("etcd service deregistered",
			slog.String("service", r.regKey),
			slog.String("key", r.serviceKey),
		)
	})
	return r.stopErr
}

func (r *registration) metadataBytes() ([]byte, error) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return json.Marshal(r.instance)
}

func (r *registration) currentLease() clientv3.LeaseID {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.leaseID
}

func (r *registration) replaceLease(id clientv3.LeaseID, cancel context.CancelFunc) {
	r.mu.Lock()
	prev := r.leaseCancel
	r.leaseID = id
	r.leaseCancel = cancel
	r.mu.Unlock()
	if prev != nil {
		prev()
	}
}

func (r *registration) cancelCurrentLease() {
	r.mu.RLock()
	cancel := r.leaseCancel
	r.mu.RUnlock()
	if cancel != nil {
		cancel()
	}
}

func (r *registration) establishLease(callCtx context.Context) (<-chan *clientv3.LeaseKeepAliveResponse, int64, error) {
	leaseCtx, leaseCancel := context.WithCancel(r.ctx)
	opParent := leaseCtx
	if callCtx != nil {
		opParent = callCtx
	}
	opCtx, opCancel := context.WithTimeout(opParent, r.backend.dialTimeout)

	grant, err := r.backend.client.Grant(opCtx, r.backend.leaseSec)
	if err != nil {
		opCancel()
		leaseCancel()
		return nil, 0, err
	}
	cleanup := func() {
		opCancel()
		leaseCancel()
		revokeCtx, cancel := context.WithTimeout(context.Background(), r.backend.dialTimeout)
		defer cancel()
		_, _ = r.backend.client.Revoke(revokeCtx, grant.ID)
	}

	payload, err := r.metadataBytes()
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	put, err := r.backend.client.Put(opCtx, r.serviceKey, string(payload), clientv3.WithLease(grant.ID))
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	opCancel()

	keepAlive, err := r.backend.client.KeepAlive(leaseCtx, grant.ID)
	if err != nil {
		cleanup()
		return nil, 0, err
	}
	if r.ctx.Err() != nil {
		cleanup()
		return nil, 0, r.ctx.Err()
	}

	r.replaceLease(grant.ID, leaseCancel)
	var rev int64
	if put.Header != nil {
		rev = put.Header.Revision
	}
	return keepAlive, rev, nil
}

func (r *registration) start(keepAlive <-chan *clientv3.LeaseKeepAliveResponse, revision int64) {
	// 仅在注册了回调时才启动分发协程（不计入 lifecycleWG，允许回调重入 Deregister）。
	if r.onChange != nil && r.statusChanges != nil {
		go r.dispatchStatusChanges()
	}
	r.lifecycleWG.Add(2)
	go r.maintainLease(keepAlive)
	go func() {
		defer r.lifecycleWG.Done()
		r.watchSelfKey(revision + 1)
	}()
}

func (r *registration) maintainLease(keepAlive <-chan *clientv3.LeaseKeepAliveResponse) {
	defer r.lifecycleWG.Done()
	retryDelay := leaseRetryInitialDelay

	for {
		select {
		case <-r.ctx.Done():
			return
		case _, ok := <-keepAlive:
			if ok {
				retryDelay = leaseRetryInitialDelay
				continue
			}
		}

		r.cancelCurrentLease()
		r.backend.logWarn("etcd service lease lost",
			slog.String("service", r.regKey),
			slog.String("key", r.serviceKey),
		)

		for {
			timer := time.NewTimer(retryDelay)
			select {
			case <-r.ctx.Done():
				timer.Stop()
				return
			case <-timer.C:
			}

			nextKA, _, err := r.establishLease(nil)
			if err == nil {
				keepAlive = nextKA
				retryDelay = leaseRetryInitialDelay
				r.backend.logInfo("etcd service lease restored",
					slog.String("service", r.regKey),
					slog.String("key", r.serviceKey),
					slog.Int64("lease", int64(r.currentLease())),
				)
				break
			}
			if r.ctx.Err() != nil {
				return
			}
			r.backend.logWarn("etcd service lease restore failed",
				slog.String("service", r.regKey),
				slog.String("error", err.Error()),
				slog.Duration("retry", retryDelay),
			)
			retryDelay = min(retryDelay*2, leaseRetryMaxDelay)
		}
	}
}

func (r *registration) watchSelfKey(nextRevision int64) {
	extractErr := r.watchErrExtractor
	if extractErr == nil {
		extractErr = func(resp clientv3.WatchResponse) error { return resp.Err() }
	}
	retryDelay := watchRetryInitialDelay
	for {
		if r.ctx.Err() != nil {
			return
		}
		watchCh := r.backend.client.Watch(r.ctx, r.serviceKey, clientv3.WithRev(nextRevision))
		restart := false
		restartImmediately := false
		needResync := false
		receivedValidResponse := false

		for !restart {
			select {
			case <-r.ctx.Done():
				return
			case resp, ok := <-watchCh:
				if !ok {
					needResync = true
					restart = true
					continue
				}
				if resp.CompactRevision > 0 {
					r.backend.logWarn("etcd self-key watch compacted, resyncing",
						slog.String("service", r.regKey),
						slog.Int64("compact_revision", resp.CompactRevision),
					)
					var resynced bool
					nextRevision, resynced = r.resyncSelfKey()
					if !resynced {
						return
					}
					receivedValidResponse = true
					restart = true
					restartImmediately = true
					continue
				}
				if resp.Canceled {
					if r.ctx.Err() != nil {
						return
					}
					watchErr := extractErr(resp)
					if !isRetriableWatchError(watchErr) {
						r.backend.logWarn("etcd self-key watch canceled permanently",
							slog.String("service", r.regKey),
							slog.Any("error", watchErr),
						)
						return
					}
					r.backend.logWarn("etcd self-key watch canceled with retriable error, retrying",
						slog.String("service", r.regKey),
						slog.Any("error", watchErr),
					)
					needResync = true
					restart = true
					continue
				}
				receivedValidResponse = true
				r.applySelfEvents(resp.Events)
				if resp.Header != nil && resp.Header.Revision >= nextRevision {
					nextRevision = resp.Header.Revision + 1
				}
			}
		}

		if receivedValidResponse {
			retryDelay = watchRetryInitialDelay
		}
		if restartImmediately {
			continue
		}
		if !waitTimer(r.ctx, retryDelay) {
			return
		}
		retryDelay = min(retryDelay*2, watchRetryMaxDelay)

		if needResync {
			var resynced bool
			nextRevision, resynced = r.resyncSelfKey()
			if !resynced {
				return
			}
		}
	}
}

func (r *registration) resyncSelfKey() (int64, bool) {
	retryDelay := watchRetryInitialDelay
	for {
		opCtx, opCancel := context.WithTimeout(r.ctx, r.backend.dialTimeout)
		resp, err := r.backend.client.Get(opCtx, r.serviceKey)
		opCancel()
		if err == nil && resp.Header != nil {
			events := make([]*clientv3.Event, 0, len(resp.Kvs))
			for _, kv := range resp.Kvs {
				events = append(events, &clientv3.Event{Type: mvccpb.PUT, Kv: kv})
			}
			r.applySelfEvents(events)
			return resp.Header.Revision + 1, true
		}
		if r.ctx.Err() != nil {
			return 0, false
		}
		if err != nil && !isRetriableWatchError(err) {
			r.backend.logWarn("etcd self-key resync permanent error",
				slog.String("service", r.regKey),
				slog.String("error", err.Error()),
			)
			return 0, false
		}
		if !waitTimer(r.ctx, retryDelay) {
			return 0, false
		}
		retryDelay = min(retryDelay*2, watchRetryMaxDelay)
	}
}

func (r *registration) applySelfEvents(events []*clientv3.Event) {
	for _, ev := range events {
		if ev == nil || ev.Kv == nil {
			continue
		}
		if ev.Type == mvccpb.DELETE {
			if r.ctx.Err() != nil {
				return
			}
			// 自身注册 key 被外部误删但租约仍在时，触发重新建租约与 Put 自愈
			r.backend.logWarn("etcd self-key deleted externally, triggering lease restore",
				slog.String("service", r.regKey),
				slog.String("key", r.serviceKey),
			)
			r.cancelCurrentLease()
			continue
		}
		if ev.Type != mvccpb.PUT {
			continue
		}
		var updated naming.Instance
		if err := json.Unmarshal(ev.Kv.Value, &updated); err != nil {
			continue
		}
		r.mu.Lock()
		updated.ID = r.instance.ID
		updated.ServiceName = r.instance.ServiceName
		updated.Address = r.instance.Address
		updated.RegisterTime = r.instance.RegisterTime
		r.instance = updated.Clone()
		r.mu.Unlock()

		if r.onChange == nil || r.statusChanges == nil {
			continue
		}
		select {
		case <-r.ctx.Done():
			return
		case r.statusChanges <- updated.Clone():
		}
	}
}

func (r *registration) dispatchStatusChanges() {
	for {
		select {
		case <-r.ctx.Done():
			return
		default:
		}
		select {
		case <-r.ctx.Done():
			return
		case inst := <-r.statusChanges:
			if r.ctx.Err() != nil {
				return
			}
			if r.onChange != nil {
				r.onChange(inst.Clone())
			}
		}
	}
}
