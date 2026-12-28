package metrics

import (
	"context"
	"fmt"
	"testing"

	"go.opentelemetry.io/otel/metric/noop"
)

func TestRecorderSupportsMultipleIndependentInstances(t *testing.T) {
	if _, err := NewRecorder(nil, "app"); err == nil {
		t.Fatal("NewRecorder(nil) succeeded, want error")
	}

	meter := noop.NewMeterProvider().Meter("test")
	r1, err := NewRecorder(meter, "svc_a")
	if err != nil {
		t.Fatal(err)
	}
	r2, err := NewRecorder(meter, "svc_b")
	if err != nil {
		t.Fatal(err)
	}

	ctx := context.Background()
	r1.RecordServerRequest(ctx, "/svcA/Op", "OK", 0.01)
	r2.RecordClientRequest(ctx, "/svcB/Op", "OK", 0.02)

	var nilRec *Recorder
	nilRec.RecordServerRequest(ctx, "/nil/Op", "OK", 0.01)
	nilRec.RecordClientRequest(ctx, "/nil/Op", "OK", 0.01)
}

func TestRequestMetricOptionsCacheIsBounded(t *testing.T) {
	rec := &Recorder{}
	for index := range maxRequestMetricOptions + 100 {
		rec.optionsFor(
			fmt.Sprintf("/service/method-%d", index),
			"OK",
		)
	}

	entries := 0
	rec.options.Range(func(_, _ any) bool {
		entries++
		return true
	})
	if entries > maxRequestMetricOptions {
		t.Fatalf("cached option entries = %d, want at most %d", entries, maxRequestMetricOptions)
	}

	overflow := rec.optionsFor("/unbounded/method-999999", "OK")
	overflowAgain := rec.optionsFor("/unbounded/method-888888", "OK")
	if overflow != overflowAgain {
		t.Fatal("overflow methods did not share bounded overflow option instance")
	}
}

func BenchmarkRecorderRecordServerRequest(b *testing.B) {
	meter := noop.NewMeterProvider().Meter("benchmark")
	rec, err := NewRecorder(meter, "benchmark")
	if err != nil {
		b.Fatal(err)
	}
	ctx := context.Background()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		rec.RecordServerRequest(ctx, "/users.Get", "OK", 0.001)
	}
}
