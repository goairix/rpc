// Package k8s 提供基于 Kubernetes EndpointSlice（discovery.k8s.io/v1）的只读服务发现子模块。
// 在 Kubernetes 中服务注册与生命周期由 Deployment/Service/ReadinessProbe 托管，因此本包刻意不实现 naming.Registrar。
package k8s

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goairix/rpc/naming"
	corev1 "k8s.io/api/core/v1"
	discoveryv1 "k8s.io/api/discovery/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/util/validation"
	"k8s.io/apimachinery/pkg/watch"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
)

const (
	defaultNamespace        = "default"
	defaultWeightAnnotation = "rpc.goairix.io/weight"
	serviceAccountNSFile    = "/var/run/secrets/kubernetes.io/serviceaccount/namespace"
	defaultListTimeout      = 15 * time.Second
	watchRetryInitialDelay  = 100 * time.Millisecond
	watchRetryMaxDelay      = 5 * time.Second
)

// ErrDiscoveryClosed 当向已关闭的 K8s Discovery 发起操作时返回。
var ErrDiscoveryClosed = errors.New("k8s naming discovery is closed")

// Config 配置 Kubernetes EndpointSlice 只读发现后端。
// 仅需最小 RBAC 权限：discovery.k8s.io/endpointslices 的 get/list/watch。
type Config struct {
	// Client 可选注入已有 kubernetes.Interface（便于复用或单测注入 fake.Clientset）。
	Client kubernetes.Interface
	// RestConfig 当 Client 为 nil 时使用；两者均为空则回退到 rest.InClusterConfig()。
	RestConfig *rest.Config
	// Namespace 目标命名空间；为空时优先读取 InCluster ServiceAccount namespace，否则回退 "default"。
	Namespace string
	// DefaultPortName 优先匹配的 EndpointSlice 端口名（如 "grpc"），未匹配时回退首个 TCP 端口。
	DefaultPortName string
	// WeightAnnotation 读取权重的 EndpointSlice 注解键（默认 "rpc.goairix.io/weight"）。
	WeightAnnotation string
	// WeightFunc 可选自定义权重计算函数（优先级高于注解）。
	WeightFunc func(ep discoveryv1.Endpoint, slice *discoveryv1.EndpointSlice) int
	Logger     *slog.Logger
}

// Discovery 实现只读 naming.Discovery，通过 List+Watch EndpointSlice 实时感知 Pod 上下线。
type Discovery struct {
	client           kubernetes.Interface
	namespace        string
	defaultPortName  string
	weightAnnotation string
	weightFunc       func(ep discoveryv1.Endpoint, slice *discoveryv1.EndpointSlice) int
	logger           *slog.Logger

	ctx    context.Context
	cancel context.CancelFunc

	mu        sync.Mutex
	closed    bool
	watchers  map[*k8sWatcher]struct{}
	closeOnce sync.Once
	closeErr  error
}

var _ naming.Discovery = (*Discovery)(nil)

// New 创建 Kubernetes EndpointSlice 服务发现后端。
func New(cfg Config) (*Discovery, error) {
	cli := cfg.Client
	if cli == nil {
		restCfg := cfg.RestConfig
		if restCfg == nil {
			var err error
			restCfg, err = rest.InClusterConfig()
			if err != nil {
				return nil, fmt.Errorf("k8s: load in-cluster config: %w", err)
			}
		}
		var err error
		cli, err = kubernetes.NewForConfig(restCfg)
		if err != nil {
			return nil, fmt.Errorf("k8s: create kubernetes client: %w", err)
		}
	}

	ns := strings.TrimSpace(cfg.Namespace)
	if ns == "" {
		if raw, err := os.ReadFile(serviceAccountNSFile); err == nil {
			ns = strings.TrimSpace(string(raw))
		}
	}
	if ns == "" {
		ns = defaultNamespace
	}

	weightAnn := cfg.WeightAnnotation
	if weightAnn == "" {
		weightAnn = defaultWeightAnnotation
	}

	ctx, cancel := context.WithCancel(context.Background())
	return &Discovery{
		client:           cli,
		namespace:        ns,
		defaultPortName:  cfg.DefaultPortName,
		weightAnnotation: weightAnn,
		weightFunc:       cfg.WeightFunc,
		logger:           cfg.Logger,
		ctx:              ctx,
		cancel:           cancel,
		watchers:         make(map[*k8sWatcher]struct{}),
	}, nil
}

func labelSelectorForService(serviceName string) (string, error) {
	if errs := validation.IsDNS1035Label(serviceName); len(errs) > 0 {
		return "", fmt.Errorf("k8s: invalid kubernetes service name %q: %s", serviceName, strings.Join(errs, "; "))
	}
	sel, err := labels.ValidatedSelectorFromSet(labels.Set{discoveryv1.LabelServiceName: serviceName})
	if err != nil {
		return "", fmt.Errorf("k8s: invalid label selector for %q: %w", serviceName, err)
	}
	return sel.String(), nil
}

// GetInstances 通过 List EndpointSlices 获取指定服务当前的全部就绪实例。
func (d *Discovery) GetInstances(ctx context.Context, serviceName string) ([]naming.Instance, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	selector, err := labelSelectorForService(serviceName)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	closed := d.closed
	d.mu.Unlock()
	if closed {
		return nil, ErrDiscoveryClosed
	}

	listCtx := ctx
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		var cancel context.CancelFunc
		listCtx, cancel = context.WithTimeout(ctx, defaultListTimeout)
		defer cancel()
	}
	list, err := d.client.DiscoveryV1().EndpointSlices(d.namespace).List(listCtx, metav1.ListOptions{
		LabelSelector: selector,
	})
	if err != nil {
		return nil, fmt.Errorf("k8s: list endpointslices for %s: %w", serviceName, err)
	}
	slicesMap := make(map[string]*discoveryv1.EndpointSlice, len(list.Items))
	for i := range list.Items {
		s := &list.Items[i]
		slicesMap[s.Name] = s
	}
	return d.buildInstances(serviceName, slicesMap), nil
}

// Watch 原子 List(RV) 获取初始 EndpointSlice 快照后，从该 RV 启动 Watch 并自动处理 410 重同步。
func (d *Discovery) Watch(ctx context.Context, serviceName string) (naming.Watcher, error) {
	if err := naming.ValidateServiceName(serviceName); err != nil {
		return nil, err
	}
	selector, err := labelSelectorForService(serviceName)
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil, ErrDiscoveryClosed
	}
	d.mu.Unlock()

	wctx, wcancel := context.WithCancel(d.ctx)
	w := &k8sWatcher{
		parent:      d,
		serviceName: serviceName,
		selector:    selector,
		ctx:         wctx,
		cancel:      wcancel,
		snapshots:   make(chan []naming.Instance, 1),
		failed:      make(chan struct{}),
		done:        make(chan struct{}),
		slices:      make(map[string]*discoveryv1.EndpointSlice),
	}

	snapCtx, snapCancel := context.WithCancel(ctx)
	stopParent := context.AfterFunc(d.ctx, snapCancel)
	rv, err := w.relist(snapCtx)
	stopParent()
	snapCancel()
	if err != nil {
		wcancel()
		return nil, err
	}
	allowBookmarks := true
	wi, err := d.client.DiscoveryV1().EndpointSlices(d.namespace).Watch(w.ctx, metav1.ListOptions{
		LabelSelector:       w.selector,
		ResourceVersion:     rv,
		AllowWatchBookmarks: allowBookmarks,
	})
	if err != nil {
		wcancel()
		return nil, fmt.Errorf("k8s: watch endpointslices for %s: %w", serviceName, err)
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		wi.Stop()
		wcancel()
		return nil, ErrDiscoveryClosed
	}
	d.watchers[w] = struct{}{}
	d.mu.Unlock()

	w.pushSnapshot(d.buildInstances(serviceName, w.slices))

	go func() {
		defer close(w.done)
		w.watchLoop(rv, wi)
	}()
	return w, nil
}

// Close 幂等关闭所有活跃 Watcher。
func (d *Discovery) Close() error {
	d.closeOnce.Do(func() {
		d.mu.Lock()
		d.closed = true
		ws := make([]*k8sWatcher, 0, len(d.watchers))
		for w := range d.watchers {
			ws = append(ws, w)
			delete(d.watchers, w)
		}
		d.mu.Unlock()

		d.cancel()
		var errs []error
		for _, w := range ws {
			if err := w.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		d.closeErr = errors.Join(errs...)
	})
	return d.closeErr
}

type k8sWatcher struct {
	parent      *Discovery
	serviceName string
	selector    string
	ctx         context.Context
	cancel      context.CancelFunc
	snapshots   chan []naming.Instance
	failed      chan struct{}
	fatalOnce   sync.Once
	fatalErr    error
	done        chan struct{}
	closeOnce   sync.Once
	slices      map[string]*discoveryv1.EndpointSlice
}

func (w *k8sWatcher) setError(err error) {
	w.fatalOnce.Do(func() {
		w.fatalErr = err
		close(w.failed)
	})
}

func isPermanentK8sError(err error) bool {
	return apierrors.IsForbidden(err) || apierrors.IsUnauthorized(err)
}

func (w *k8sWatcher) logWarn(msg string, err error) {
	if w.parent.logger != nil {
		w.parent.logger.LogAttrs(context.Background(), slog.LevelWarn, msg,
			slog.String("service", w.serviceName),
			slog.String("namespace", w.parent.namespace),
			slog.String("error", err.Error()),
		)
	}
}

func (w *k8sWatcher) relist(ctx context.Context) (string, error) {
	list, err := w.parent.client.DiscoveryV1().EndpointSlices(w.parent.namespace).List(ctx, metav1.ListOptions{
		LabelSelector: w.selector,
	})
	if err != nil {
		return "", fmt.Errorf("k8s: list endpointslices for %s: %w", w.serviceName, err)
	}
	next := make(map[string]*discoveryv1.EndpointSlice, len(list.Items))
	for i := range list.Items {
		s := list.Items[i].DeepCopy()
		next[s.Name] = s
	}
	w.slices = next
	return list.ResourceVersion, nil
}

func (w *k8sWatcher) pushSnapshot(snap []naming.Instance) {
	for {
		select {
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

func (w *k8sWatcher) watchLoop(rv string, initialWatch watch.Interface) {
	retryDelay := watchRetryInitialDelay
	needRelist := false
	wi := initialWatch

	for {
		if w.ctx.Err() != nil {
			if wi != nil {
				wi.Stop()
			}
			return
		}
		if needRelist {
			listCtx, listCancel := context.WithTimeout(w.ctx, defaultListTimeout)
			nextRV, err := w.relist(listCtx)
			listCancel()
			if err != nil {
				if w.ctx.Err() != nil {
					return
				}
				w.logWarn("k8s endpointslice relist failed", err)
				if isPermanentK8sError(err) {
					w.setError(err)
					return
				}
				if !waitDelay(w.ctx, retryDelay) {
					return
				}
				retryDelay = min(retryDelay*2, watchRetryMaxDelay)
				continue
			}
			rv = nextRV
			needRelist = false
			retryDelay = watchRetryInitialDelay
			w.pushSnapshot(w.parent.buildInstances(w.serviceName, w.slices))
		}

		if wi == nil {
			allowBookmarks := true
			var err error
			wi, err = w.parent.client.DiscoveryV1().EndpointSlices(w.parent.namespace).Watch(w.ctx, metav1.ListOptions{
				LabelSelector:       w.selector,
				ResourceVersion:     rv,
				AllowWatchBookmarks: allowBookmarks,
			})
			if err != nil {
				if w.ctx.Err() != nil {
					return
				}
				w.logWarn("k8s endpointslice watch failed", err)
				if isPermanentK8sError(err) {
					w.setError(err)
					return
				}
				needRelist = true
				if !waitDelay(w.ctx, retryDelay) {
					return
				}
				retryDelay = min(retryDelay*2, watchRetryMaxDelay)
				continue
			}
		}

		restart := false
		for !restart {
			select {
			case <-w.ctx.Done():
				wi.Stop()
				return
			case ev, ok := <-wi.ResultChan():
				if !ok {
					wi.Stop()
					wi = nil
					needRelist = true
					restart = true
					continue
				}
				if ev.Type == watch.Error {
					wi.Stop()
					wi = nil
					if st, ok := ev.Object.(*metav1.Status); ok && st != nil {
						statusErr := apierrors.FromObject(st)
						w.logWarn("k8s endpointslice watch error event", statusErr)
						if isPermanentK8sError(statusErr) {
							w.setError(statusErr)
							return
						}
					}
					needRelist = true
					restart = true
					continue
				}
				if ev.Type == watch.Bookmark {
					if slice, ok := ev.Object.(*discoveryv1.EndpointSlice); ok && slice != nil && slice.ResourceVersion != "" {
						rv = slice.ResourceVersion
					}
					continue
				}
				slice, ok := ev.Object.(*discoveryv1.EndpointSlice)
				if !ok || slice == nil {
					continue
				}
				retryDelay = watchRetryInitialDelay
				if slice.ResourceVersion != "" {
					rv = slice.ResourceVersion
				}
				switch ev.Type {
				case watch.Added, watch.Modified:
					w.slices[slice.Name] = slice.DeepCopy()
					w.pushSnapshot(w.parent.buildInstances(w.serviceName, w.slices))
				case watch.Deleted:
					delete(w.slices, slice.Name)
					w.pushSnapshot(w.parent.buildInstances(w.serviceName, w.slices))
				}
			}
		}

		if !waitDelay(w.ctx, retryDelay) {
			return
		}
		retryDelay = min(retryDelay*2, watchRetryMaxDelay)
	}
}

func (w *k8sWatcher) Next(ctx context.Context) ([]naming.Instance, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	select {
	case <-w.failed:
		return nil, w.fatalErr
	case <-w.ctx.Done():
		return nil, ErrDiscoveryClosed
	case <-ctx.Done():
		return nil, ctx.Err()
	default:
	}
	select {
	case snap := <-w.snapshots:
		return snap, nil
	case <-w.failed:
		return nil, w.fatalErr
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-w.ctx.Done():
		return nil, ErrDiscoveryClosed
	}
}

func (w *k8sWatcher) Close() error {
	w.closeOnce.Do(func() {
		w.cancel()
		w.parent.mu.Lock()
		delete(w.parent.watchers, w)
		w.parent.mu.Unlock()
		<-w.done
	})
	return nil
}

func (d *Discovery) buildInstances(serviceName string, slicesMap map[string]*discoveryv1.EndpointSlice) []naming.Instance {
	instances := make([]naming.Instance, 0)
	for _, slice := range slicesMap {
		if slice == nil {
			continue
		}
		port, ok := selectPort(slice.Ports, d.defaultPortName)
		if !ok {
			continue
		}
		for _, ep := range slice.Endpoints {
			if !isEndpointReady(ep.Conditions) {
				continue
			}
			weight := d.resolveWeight(ep, slice)
			meta := map[string]string{
				"k8s_namespace": slice.Namespace,
				"k8s_slice":     slice.Name,
			}
			if ep.Zone != nil && *ep.Zone != "" {
				meta["zone"] = *ep.Zone
			}
			if ep.NodeName != nil && *ep.NodeName != "" {
				meta["node"] = *ep.NodeName
			}
			for _, addr := range ep.Addresses {
				if addr == "" {
					continue
				}
				id := fmt.Sprintf("%s/%s:%d", slice.Name, addr, port)
				if ep.TargetRef != nil && ep.TargetRef.UID != "" {
					if len(ep.Addresses) == 1 {
						id = string(ep.TargetRef.UID)
					} else {
						id = fmt.Sprintf("%s/%s", ep.TargetRef.UID, addr)
					}
				}
				instMeta := meta
				if len(ep.Addresses) > 1 {
					instMeta = maps.Clone(meta)
				}
				instances = append(instances, naming.Instance{
					ID:          id,
					ServiceName: serviceName,
					Address:     net.JoinHostPort(addr, strconv.Itoa(int(port))),
					Weight:      weight,
					Status:      naming.StatusUp,
					Metadata:    instMeta,
				})
			}
		}
	}
	return instances
}

func isEndpointReady(cond discoveryv1.EndpointConditions) bool {
	if cond.Terminating != nil && *cond.Terminating {
		return false
	}
	if cond.Ready == nil {
		return false
	}
	return *cond.Ready
}

func selectPort(ports []discoveryv1.EndpointPort, preferredName string) (int32, bool) {
	if preferredName != "" {
		for _, p := range ports {
			if p.Name != nil && *p.Name == preferredName && p.Port != nil && *p.Port > 0 &&
				(p.Protocol == nil || *p.Protocol == corev1.ProtocolTCP) {
				return *p.Port, true
			}
		}
	}
	for _, p := range ports {
		if p.Port == nil || *p.Port <= 0 {
			continue
		}
		if p.Protocol == nil || *p.Protocol == corev1.ProtocolTCP {
			return *p.Port, true
		}
	}
	return 0, false
}

func (d *Discovery) resolveWeight(ep discoveryv1.Endpoint, slice *discoveryv1.EndpointSlice) int {
	if d.weightFunc != nil {
		if w := d.weightFunc(ep, slice); w > 0 {
			return w
		}
	}
	if raw, ok := slice.Annotations[d.weightAnnotation]; ok {
		if parsed, err := strconv.Atoi(strings.TrimSpace(raw)); err == nil && parsed > 0 {
			return parsed
		}
	}
	return naming.DefaultWeight
}

func waitDelay(ctx context.Context, delay time.Duration) bool {
	t := time.NewTimer(delay)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
