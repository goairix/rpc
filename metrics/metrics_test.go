package metrics

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/otel/metric/noop"
)

func BenchmarkRecordRequest(b *testing.B) {
	meter := noop.NewMeterProvider().Meter("benchmark")
	if err := SetMeter(meter, "benchmark"); err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		RecordRequest(ctx, "/users.Get", "OK", 0.001)
	}
}

func TestRequestMetricOptionsCacheIsBounded(t *testing.T) {
	instruments := &requestMetrics{}
	for index := range maxRequestMetricOptions + 100 {
		instruments.optionsFor(
			fmt.Sprintf("/service/method-%d", index),
			"OK",
		)
	}

	entries := 0
	instruments.options.Range(func(_, _ any) bool {
		entries++
		return true
	})
	if entries > maxRequestMetricOptions {
		t.Fatalf(
			"cached option entries = %d, want at most %d",
			entries,
			maxRequestMetricOptions,
		)
	}

	overflow := instruments.optionsFor("/unbounded/method-999999", "OK")
	overflowAgain := instruments.optionsFor("/unbounded/method-888888", "OK")
	if overflow != overflowAgain {
		t.Fatal("overflow methods did not share bounded overflow option instance")
	}
}
