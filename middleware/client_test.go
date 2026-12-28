package middleware

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/goairix/rpc/metrics"
	"go.opentelemetry.io/otel/metric/noop"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestClientTimeoutInjectsOnlyWhenMissingDeadline(t *testing.T) {
	interceptor := ClientTimeout(200 * time.Millisecond)

	var seenDeadline time.Time
	var hadDeadline bool
	err := interceptor(
		context.Background(),
		"/svc/Op",
		nil,
		nil,
		nil,
		func(ctx context.Context, _ string, _, _ interface{}, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			seenDeadline, hadDeadline = ctx.Deadline()
			return nil
		},
	)
	if err != nil || !hadDeadline || time.Until(seenDeadline) > 250*time.Millisecond {
		t.Fatalf("injected deadline = %v (ok=%v), err=%v", seenDeadline, hadDeadline, err)
	}

	// 调用方已有更长/明确 deadline 时保持原 deadline 不覆盖
	existingCtx, cancel := context.WithTimeout(context.Background(), time.Hour)
	defer cancel()
	wantDeadline, _ := existingCtx.Deadline()
	err = interceptor(
		existingCtx,
		"/svc/Op",
		nil,
		nil,
		nil,
		func(ctx context.Context, _ string, _, _ interface{}, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
			got, _ := ctx.Deadline()
			if !got.Equal(wantDeadline) {
				t.Fatalf("deadline overwritten: got %v, want %v", got, wantDeadline)
			}
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
}

func TestClientLoggingAndMetrics(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))
	rec, err := metrics.NewRecorder(noop.NewMeterProvider().Meter("test"), "client_test")
	if err != nil {
		t.Fatal(err)
	}

	wantErr := status.Error(codes.Unavailable, "down")
	err = ClientLogging(log)(
		context.Background(),
		"/svc/Call",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			return wantErr
		},
	)
	if err != wantErr {
		t.Fatalf("err = %v, want %v", err, wantErr)
	}
	if !strings.Contains(buf.String(), `"role":"client"`) || !strings.Contains(buf.String(), `"method":"/svc/Call"`) {
		t.Fatalf("unexpected client log: %s", buf.String())
	}

	err = ClientMetrics(rec)(
		context.Background(),
		"/svc/Call",
		nil,
		nil,
		nil,
		func(context.Context, string, interface{}, interface{}, *grpc.ClientConn, ...grpc.CallOption) error {
			return nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}

	_, err = StreamClientMetrics(rec)(
		context.Background(),
		&grpc.StreamDesc{},
		nil,
		"/svc/Stream",
		func(context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			return nil, nil
		},
	)
	if err != nil {
		t.Fatal(err)
	}
}
