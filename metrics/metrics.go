package metrics

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

// Recorder 封装实例级 OpenTelemetry RPC 指标采集器，支持服务端与客户端指标记录，
// 并对属性集合进行有界缓存，防止高基数标签引发内存泄漏。
type Recorder struct {
	serverCounter metric.Int64Counter
	serverLatency metric.Float64Histogram
	clientCounter metric.Int64Counter
	clientLatency metric.Float64Histogram

	options         sync.Map // requestMetricKey -> *requestMetricOptions
	optionsCount    atomic.Uint32
	overflowOptions sync.Map // status -> *requestMetricOptions
	overflowCount   atomic.Uint32
}

type requestMetricKey struct {
	method string
	status string
}

type requestMetricOptions struct {
	counter []metric.AddOption
	latency []metric.RecordOption
}

const (
	maxRequestMetricOptions  = 1024
	maxOverflowStatusOptions = 64
	overflowMethodLabel      = "_other"
	overflowStatusLabel      = "_other"
)

// NewRecorder 基于指定的 OpenTelemetry Meter 创建实例级 RPC 指标采集器。
func NewRecorder(m metric.Meter, namespace string) (*Recorder, error) {
	if m == nil {
		return nil, errors.New("metrics: nil meter")
	}
	prefix := ""
	if namespace != "" {
		prefix = namespace + "_"
	}

	serverCounter, err := m.Int64Counter(
		fmt.Sprintf("%srpc_server_requests_total", prefix),
		metric.WithDescription("Total number of gRPC server requests"),
	)
	if err != nil {
		return nil, err
	}
	serverLatency, err := m.Float64Histogram(
		fmt.Sprintf("%srpc_server_request_duration_seconds", prefix),
		metric.WithDescription("gRPC server request duration in seconds"),
	)
	if err != nil {
		return nil, err
	}
	clientCounter, err := m.Int64Counter(
		fmt.Sprintf("%srpc_client_requests_total", prefix),
		metric.WithDescription("Total number of gRPC client requests"),
	)
	if err != nil {
		return nil, err
	}
	clientLatency, err := m.Float64Histogram(
		fmt.Sprintf("%srpc_client_request_duration_seconds", prefix),
		metric.WithDescription("gRPC client request duration in seconds"),
	)
	if err != nil {
		return nil, err
	}

	return &Recorder{
		serverCounter: serverCounter,
		serverLatency: serverLatency,
		clientCounter: clientCounter,
		clientLatency: clientLatency,
	}, nil
}

func newMetricOptions(method, status string) *requestMetricOptions {
	counterSet := attribute.NewSet(
		attribute.String("method", method),
		attribute.String("status", status),
	)
	latencySet := attribute.NewSet(attribute.String("method", method))
	return &requestMetricOptions{
		counter: []metric.AddOption{metric.WithAttributeSet(counterSet)},
		latency: []metric.RecordOption{metric.WithAttributeSet(latencySet)},
	}
}

func (r *Recorder) overflowOptionFor(status string) *requestMetricOptions {
	if cached, ok := r.overflowOptions.Load(status); ok {
		return cached.(*requestMetricOptions)
	}
	for {
		count := r.overflowCount.Load()
		if count >= maxOverflowStatusOptions {
			if cached, ok := r.overflowOptions.Load(overflowStatusLabel); ok {
				return cached.(*requestMetricOptions)
			}
			fallback := newMetricOptions(overflowMethodLabel, overflowStatusLabel)
			actual, _ := r.overflowOptions.LoadOrStore(overflowStatusLabel, fallback)
			return actual.(*requestMetricOptions)
		}
		if !r.overflowCount.CompareAndSwap(count, count+1) {
			continue
		}
		opt := newMetricOptions(overflowMethodLabel, status)
		actual, loaded := r.overflowOptions.LoadOrStore(status, opt)
		if loaded {
			r.overflowCount.Add(^uint32(0))
		}
		return actual.(*requestMetricOptions)
	}
}

func (r *Recorder) optionsFor(method, status string) *requestMetricOptions {
	key := requestMetricKey{method: method, status: status}
	if cached, ok := r.options.Load(key); ok {
		return cached.(*requestMetricOptions)
	}

	for {
		count := r.optionsCount.Load()
		if count >= maxRequestMetricOptions {
			return r.overflowOptionFor(status)
		}
		if !r.optionsCount.CompareAndSwap(count, count+1) {
			continue
		}
		options := newMetricOptions(method, status)
		actual, loaded := r.options.LoadOrStore(key, options)
		if loaded {
			r.optionsCount.Add(^uint32(0))
		}
		return actual.(*requestMetricOptions)
	}
}

// RecordServerRequest 记录一次服务端 RPC 请求计数与耗时。r 为 nil 时静默忽略。
func (r *Recorder) RecordServerRequest(ctx context.Context, method, status string, duration float64) {
	if r == nil {
		return
	}
	opts := r.optionsFor(method, status)
	r.serverCounter.Add(ctx, 1, opts.counter...)
	r.serverLatency.Record(ctx, duration, opts.latency...)
}

// RecordClientRequest 记录一次客户端 RPC 请求计数与耗时。r 为 nil 时静默忽略。
func (r *Recorder) RecordClientRequest(ctx context.Context, method, status string, duration float64) {
	if r == nil {
		return
	}
	opts := r.optionsFor(method, status)
	r.clientCounter.Add(ctx, 1, opts.counter...)
	r.clientLatency.Record(ctx, duration, opts.latency...)
}
