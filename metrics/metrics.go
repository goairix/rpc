package metrics

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
)

type requestMetrics struct {
	requestCounter  metric.Int64Counter
	requestLatency  metric.Float64Histogram
	options         sync.Map
	optionsCount    atomic.Uint32
	overflowOptions sync.Map // status -> *requestMetricOptions（固定 method="_other"，防止指标基数爆炸）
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

var currentMetrics atomic.Pointer[requestMetrics]

const (
	maxRequestMetricOptions  = 1024
	maxOverflowStatusOptions = 64
	overflowMethodLabel      = "_other"
	overflowStatusLabel      = "_other"
)

func newMetricOptions(method, status string) *requestMetricOptions {
	counterSet := attribute.NewSet(
		attribute.String("method", method),
		attribute.String("status", status),
	)
	latencySet := attribute.NewSet(attribute.String("method", method))
	return &requestMetricOptions{
		counter: []metric.AddOption{
			metric.WithAttributeSet(counterSet),
		},
		latency: []metric.RecordOption{
			metric.WithAttributeSet(latencySet),
		},
	}
}

func (m *requestMetrics) overflowOptionFor(status string) *requestMetricOptions {
	if cached, ok := m.overflowOptions.Load(status); ok {
		return cached.(*requestMetricOptions)
	}
	for {
		count := m.overflowCount.Load()
		if count >= maxOverflowStatusOptions {
			if cached, ok := m.overflowOptions.Load(overflowStatusLabel); ok {
				return cached.(*requestMetricOptions)
			}
			fallback := newMetricOptions(overflowMethodLabel, overflowStatusLabel)
			actual, _ := m.overflowOptions.LoadOrStore(overflowStatusLabel, fallback)
			return actual.(*requestMetricOptions)
		}
		if !m.overflowCount.CompareAndSwap(count, count+1) {
			continue
		}
		opt := newMetricOptions(overflowMethodLabel, status)
		actual, loaded := m.overflowOptions.LoadOrStore(status, opt)
		if loaded {
			m.overflowCount.Add(^uint32(0))
		}
		return actual.(*requestMetricOptions)
	}
}

func (m *requestMetrics) optionsFor(
	method string,
	status string,
) *requestMetricOptions {
	key := requestMetricKey{method: method, status: status}
	if cached, ok := m.options.Load(key); ok {
		return cached.(*requestMetricOptions)
	}

	for {
		count := m.optionsCount.Load()
		if count >= maxRequestMetricOptions {
			return m.overflowOptionFor(status)
		}
		if !m.optionsCount.CompareAndSwap(count, count+1) {
			continue
		}
		options := newMetricOptions(method, status)
		actual, loaded := m.options.LoadOrStore(key, options)
		if loaded {
			m.optionsCount.Add(^uint32(0))
		}
		return actual.(*requestMetricOptions)
	}
}

// SetMeter 从外部设置 meter
func SetMeter(m metric.Meter, name string) error {
	requestCounter, err := m.Int64Counter(
		fmt.Sprintf("%s_rpc_requests_total", name),
		metric.WithDescription("Total number of RPC requests"),
	)
	if err != nil {
		return err
	}

	requestLatency, err := m.Float64Histogram(
		fmt.Sprintf("%s_rpc_request_duration_seconds", name),
		metric.WithDescription("RPC request duration in seconds"),
	)
	if err != nil {
		return err
	}

	currentMetrics.Store(&requestMetrics{
		requestCounter: requestCounter,
		requestLatency: requestLatency,
	})
	return nil
}

func RecordRequest(ctx context.Context, method, status string, duration float64) {
	instruments := currentMetrics.Load()
	if instruments == nil {
		return
	}

	options := instruments.optionsFor(method, status)
	instruments.requestCounter.Add(ctx, 1, options.counter...)
	instruments.requestLatency.Record(ctx, duration, options.latency...)
}
