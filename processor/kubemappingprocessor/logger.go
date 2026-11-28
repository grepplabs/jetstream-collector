package kubemappingprocessor

import (
	"fmt"
	"strings"
	"sync"

	"github.com/go-logr/logr"
	"github.com/go-logr/zapr"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	ctrl "sigs.k8s.io/controller-runtime"
	zlog "sigs.k8s.io/controller-runtime/pkg/log/zap"
)

var setGlobalLogger sync.Once

func ensureGlobalControllerRuntimeLogger(collectorLogger *zap.Logger) {
	if collectorLogger == nil {
		return
	}
	setGlobalLogger.Do(func() {
		ctrl.SetLogger(zapr.NewLogger(collectorLogger.Named("controller-runtime")))
	})
}

// With no logger options set, the manager logs through the Collector's
// logger for this component. With any option set, it gets its own zap
// logger built from them, as before, but only for this instance.
func controllerRuntimeLogger(cfg LoggerConfig, collectorLogger *zap.Logger) (logr.Logger, error) {
	if cfg == (LoggerConfig{}) {
		if collectorLogger == nil {
			collectorLogger = zap.NewNop()
		}
		return zapr.NewLogger(collectorLogger.Named("controller-runtime")), nil
	}
	opts, err := controllerRuntimeLoggerOptions(cfg)
	if err != nil {
		return logr.Logger{}, err
	}
	return zlog.New(opts...), nil
}

func controllerRuntimeLoggerOptions(cfg LoggerConfig) ([]zlog.Opts, error) {
	opts := make([]zlog.Opts, 0, 4)
	if cfg.Development {
		opts = append(opts, zlog.UseDevMode(true))
	}

	if encoder, ok := normalizeLoggerValue(cfg.Encoder); ok {
		switch encoder {
		case "json":
			opts = append(opts, zlog.JSONEncoder())
		case "console":
			opts = append(opts, zlog.ConsoleEncoder())
		default:
			return nil, fmt.Errorf(`logger.encoder must be %q or %q`, "json", "console")
		}
	}

	if level, ok := normalizeLoggerValue(cfg.Level); ok {
		parsed, err := parseZapLevel(level)
		if err != nil {
			return nil, fmt.Errorf("logger.level: %w", err)
		}
		opts = append(opts, zlog.Level(parsed))
	}

	if stacktrace, ok := normalizeLoggerValue(cfg.StacktraceLevel); ok {
		parsed, err := parseZapLevel(stacktrace)
		if err != nil {
			return nil, fmt.Errorf("logger.stacktrace_level: %w", err)
		}
		opts = append(opts, zlog.StacktraceLevel(parsed))
	}

	return opts, nil
}

func normalizeLoggerValue(v string) (string, bool) {
	v = strings.TrimSpace(v)
	if v == "" {
		return "", false
	}
	return strings.ToLower(v), true
}

func parseZapLevel(v string) (zapcore.Level, error) {
	switch v {
	case "debug":
		return zapcore.DebugLevel, nil
	case "info":
		return zapcore.InfoLevel, nil
	case "warn":
		return zapcore.WarnLevel, nil
	case "error":
		return zapcore.ErrorLevel, nil
	default:
		return 0, fmt.Errorf(`must be one of %q, %q, %q, %q`, "debug", "info", "warn", "error")
	}
}
