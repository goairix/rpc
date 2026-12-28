package nacos

import (
	"context"
	"fmt"
	"log/slog"
	"maps"
	"math"
	"net"
	"strconv"
	"strings"
	"sync"

	"github.com/goairix/rpc/naming"
	"github.com/nacos-group/nacos-sdk-go/v2/model"
	"github.com/nacos-group/nacos-sdk-go/v2/vo"
)

// isEmptyInstanceListError 精确识别 Nacos SDK 的“实例列表为空”提示，
// 避免把网络/服务端异常（如 "request server return empty"）误判为空列表导致摘除全部健康节点。
func isEmptyInstanceListError(err error) bool {
	if err == nil {
		return false
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "instance list is empty") || strings.Contains(msg, "hosts is empty")
}

// GetInstances 查询 Nacos 中指定服务的健康实例列表。
func (b *Backend) GetInstances(_ context.Context, serviceName string) ([]naming.Instance, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	b.mu.Lock()
	closed := b.closed
	b.mu.Unlock()
	if closed {
		return nil, ErrBackendClosed
	}

	raw, err := b.client.SelectInstances(vo.SelectInstancesParam{
		ServiceName: serviceName,
		GroupName:   b.groupName,
		Clusters:    []string{b.clusterName},
		HealthyOnly: true,
	})
	if err != nil {
		if isEmptyInstanceListError(err) {
			return []naming.Instance{}, nil
		}
		return nil, fmt.Errorf("nacos: select %s: %w", serviceName, err)
	}
	return modelToInstances(serviceName, raw), nil
}

// Watch 先订阅 Nacos 推送再拉取初始快照，确保不丢事件并由首次 Next 原子交付初始状态。
func (b *Backend) Watch(ctx context.Context, serviceName string) (naming.Watcher, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil, ErrBackendClosed
	}
	b.mu.Unlock()

	w := &nacosWatcher{
		backend:     b,
		serviceName: serviceName,
		snapshots:   make(chan []naming.Instance, 1),
		closed:      make(chan struct{}),
	}
	w.param = &vo.SubscribeParam{
		ServiceName: serviceName,
		GroupName:   b.groupName,
		Clusters:    []string{b.clusterName},
		SubscribeCallback: func(services []model.Instance, err error) {
			if err != nil {
				if isEmptyInstanceListError(err) {
					w.pushSnapshot([]naming.Instance{})
					return
				}
				if b.logger != nil {
					b.logger.Warn("nacos subscribe callback error",
						slog.String("service", serviceName),
						slog.String("error", err.Error()),
					)
				}
				return
			}
			w.pushSnapshot(modelToInstances(serviceName, services))
		},
	}

	if err := b.client.Subscribe(w.param); err != nil {
		// nacos-sdk-go 在远端请求前已注册回调到 serviceInfoHolder，失败时必须显式 Unsubscribe 防泄漏。
		close(w.closed)
		_ = b.client.Unsubscribe(w.param)
		return nil, fmt.Errorf("nacos: subscribe %s: %w", serviceName, err)
	}

	initial, err := b.GetInstances(ctx, serviceName)
	if err != nil {
		close(w.closed)
		_ = b.client.Unsubscribe(w.param)
		return nil, err
	}

	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		close(w.closed)
		_ = b.client.Unsubscribe(w.param)
		return nil, ErrBackendClosed
	}
	b.watchers[w] = struct{}{}
	b.mu.Unlock()

	// 若 Subscribe 回调尚未推送，则填入初始快照
	select {
	case w.snapshots <- initial:
	default:
	}
	return w, nil
}

type nacosWatcher struct {
	backend     *Backend
	serviceName string
	param       *vo.SubscribeParam
	snapshots   chan []naming.Instance
	closed      chan struct{}
	closeOnce   sync.Once
	closeErr    error
}

func (w *nacosWatcher) pushSnapshot(snap []naming.Instance) {
	select {
	case <-w.closed:
		return
	default:
	}
	for {
		select {
		case <-w.closed:
			return
		case w.snapshots <- snap:
			return
		default:
			select {
			case <-w.snapshots:
			default:
			}
		}
	}
}

func (w *nacosWatcher) Next(ctx context.Context) ([]naming.Instance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-w.closed:
		return nil, ErrBackendClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	select {
	case snap := <-w.snapshots:
		return snap, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.closed:
		return nil, ErrBackendClosed
	}
}

func (w *nacosWatcher) Close() error {
	w.closeOnce.Do(func() {
		close(w.closed)
		w.backend.mu.Lock()
		delete(w.backend.watchers, w)
		w.backend.mu.Unlock()
		if w.param != nil {
			w.closeErr = w.backend.client.Unsubscribe(w.param)
		}
	})
	return w.closeErr
}

func modelToInstances(serviceName string, raw []model.Instance) []naming.Instance {
	instances := make([]naming.Instance, 0, len(raw))
	for _, item := range raw {
		if item.Ip == "" || item.Port == 0 {
			continue
		}
		meta := maps.Clone(item.Metadata)
		version := meta[metaKeyVersion]
		delete(meta, metaKeyVersion)
		env := meta[metaKeyEnv]
		delete(meta, metaKeyEnv)

		var tags []string
		if rawTags := strings.TrimSpace(meta[metaKeyTags]); rawTags != "" {
			for _, t := range strings.Split(rawTags, ",") {
				if trimmed := strings.TrimSpace(t); trimmed != "" {
					tags = append(tags, trimmed)
				}
			}
		}
		delete(meta, metaKeyTags)

		var registerTime int64
		if rawTS := meta[metaKeyRegisterTime]; rawTS != "" {
			if parsed, err := strconv.ParseInt(rawTS, 10, 64); err == nil {
				registerTime = parsed
			}
		}
		delete(meta, metaKeyRegisterTime)

		weight := int(math.Round(item.Weight))
		if weight <= 0 {
			weight = naming.DefaultWeight
		}
		status := naming.StatusUp
		if !item.Healthy || !item.Enable {
			status = naming.StatusDown
		}
		id := item.InstanceId
		if id == "" {
			id = fmt.Sprintf("%s:%d", item.Ip, item.Port)
		}

		instances = append(instances, naming.Instance{
			ID:           id,
			ServiceName:  serviceName,
			Address:      net.JoinHostPort(item.Ip, strconv.FormatUint(item.Port, 10)),
			Version:      version,
			Env:          env,
			Weight:       weight,
			Status:       status,
			Tags:         tags,
			Metadata:     meta,
			RegisterTime: registerTime,
		})
	}
	return instances
}
