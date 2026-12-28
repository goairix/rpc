package middleware

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"
	"time"

	rpcError "github.com/goairix/rpc/errors"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc/codes"
)

func TestLogRPCResultLevelsAndTraceID(t *testing.T) {
	var buf bytes.Buffer
	log := slog.New(slog.NewJSONHandler(&buf, &slog.HandlerOptions{Level: slog.LevelInfo}))

	// 成功请求在 Info 级别下不输出
	logRPCResult(context.Background(), log, "server", "/users.Get", time.Now(), nil)
	if buf.Len() != 0 {
		t.Fatalf("successful request emitted log at Info level: %s", buf.String())
	}

	// 携带有效 OTel SpanContext 的业务错误记为 INFO 并附带 trace_id / span_id
	tid, _ := trace.TraceIDFromHex("0102030405060708090a0b0c0d0e0f10")
	sid, _ := trace.SpanIDFromHex("0102030405060708")
	ctx := trace.ContextWithSpanContext(context.Background(), trace.NewSpanContext(trace.SpanContextConfig{
		TraceID:    tid,
		SpanID:     sid,
		TraceFlags: trace.FlagsSampled,
	}))
	bizErr := rpcError.FromError(rpcError.NewBusiness(codes.FailedPrecondition, "NO_STOCK", "no stock"))
	logRPCResult(ctx, log, "server", "/order.Create", time.Now(), bizErr)

	out := buf.String()
	if !strings.Contains(out, `"level":"INFO"`) ||
		!strings.Contains(out, `"trace_id":"0102030405060708090a0b0c0d0e0f10"`) ||
		!strings.Contains(out, `"span_id":"0102030405060708"`) {
		t.Fatalf("unexpected log output: %s", out)
	}
}
