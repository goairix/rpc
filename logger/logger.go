package logger

import (
	"sync/atomic"

	"go.uber.org/zap"
)

var defaultLogger atomic.Pointer[zap.Logger]

func Init(production bool) {
	var (
		l   *zap.Logger
		err error
	)
	if production {
		l, err = zap.NewProduction()
	} else {
		l, err = zap.NewDevelopment()
	}
	if err != nil {
		panic(err)
	}
	defaultLogger.Store(l)
}

// SetLogger 线程安全地设置默认日志器。
func SetLogger(l *zap.Logger) {
	defaultLogger.Store(l)
}

func Logger() *zap.Logger {
	return defaultLogger.Load()
}
