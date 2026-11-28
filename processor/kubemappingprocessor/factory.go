package kubemappingprocessor

import (
	"context"
	"fmt"

	"github.com/grepplabs/jetstream-collector/processor/kubemappingprocessor/internal/metadata"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/processor"
)

func NewFactory() processor.Factory {
	return processor.NewFactory(metadata.Type, func() component.Config { return NewDefaultConfig() },
		processor.WithLogs(createLogsProcessor, metadata.LogsStability),
		processor.WithMetrics(createMetricsProcessor, metadata.MetricsStability),
		processor.WithTraces(createTracesProcessor, metadata.TracesStability))
}

func createBase(settings processor.Settings, cfg component.Config) (*kubeMappingProcessor, error) {
	config := cfg.(*Config)
	if err := config.Validate(); err != nil {
		return nil, err
	}
	if len(config.Mappings) == 0 {
		return &kubeMappingProcessor{cfg: config, logger: settings.Logger}, nil
	}
	ensureGlobalControllerRuntimeLogger(settings.Logger)
	logger, err := controllerRuntimeLogger(config.Logger, settings.Logger)
	if err != nil {
		return nil, fmt.Errorf("configure controller-runtime logger: %w", err)
	}
	lookup, err := newDynamicResourceLookup(config.KubeConfig, logger, config.Mappings)
	if err != nil {
		return nil, err
	}
	mapper := newMapper(lookup, config.Cache)
	configureCacheInvalidation(lookup, mapper, config.Cache.InvalidateOnChange)
	return &kubeMappingProcessor{cfg: config, lookup: lookup, mapper: mapper, logger: settings.Logger}, nil
}

func configureCacheInvalidation(lookup ResourceLookup, mapper mapper, enabled bool) {
	if !enabled {
		return
	}
	resourceLookup, ok := lookup.(*resourceLookup)
	if !ok {
		return
	}
	cached, ok := mapper.(*cachedMapper)
	if ok {
		resourceLookup.onObjectChange = cached.InvalidateObject
	}
}

func createLogsProcessor(_ context.Context, s processor.Settings, cfg component.Config, next consumer.Logs) (processor.Logs, error) {
	p, err := createBase(s, cfg)
	if err != nil {
		return nil, err
	}
	return &logsProcessor{kubeMappingProcessor: p, next: next}, nil
}
func createMetricsProcessor(_ context.Context, s processor.Settings, cfg component.Config, next consumer.Metrics) (processor.Metrics, error) {
	p, err := createBase(s, cfg)
	if err != nil {
		return nil, err
	}
	return &metricsProcessor{kubeMappingProcessor: p, next: next}, nil
}
func createTracesProcessor(_ context.Context, s processor.Settings, cfg component.Config, next consumer.Traces) (processor.Traces, error) {
	p, err := createBase(s, cfg)
	if err != nil {
		return nil, err
	}
	return &tracesProcessor{kubeMappingProcessor: p, next: next}, nil
}
