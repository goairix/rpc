package middleware

import (
	"testing"
	"time"

	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestLogRPCResultDoesNotEmitSuccessfulRequestsAtInfoLevel(t *testing.T) {
	core, observed := observer.New(zap.InfoLevel)
	logRpcResult(zap.New(core), "/users.Get", time.Now(), nil)

	if got := observed.Len(); got != 0 {
		t.Fatalf("successful request logs at info level = %d, want 0", got)
	}
}
