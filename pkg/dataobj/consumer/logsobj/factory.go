package logsobj

import (
	"github.com/grafana/loki/v3/pkg/scratch"
)

// A BuilderFactory is used to create builders.
type BuilderFactory struct {
	cfg          BuilderConfig
	scratchStore scratch.Store
	metrics      *BuilderMetrics
}

// NewBuilderFactory validates the config, reports related metrics, and returns a factory that is prepared to create new
// builders.
func NewBuilderFactory(cfg BuilderConfig, scratchStore scratch.Store, metrics *BuilderMetrics) (*BuilderFactory, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}

	metrics.ObserveConfig(cfg)

	return &BuilderFactory{
		cfg:          cfg,
		scratchStore: scratchStore,
		metrics:      metrics,
	}, nil
}

// NewBuilder returns a new builder, or an error. The registerer is optional.
// No metrics will be registered if the registerer is nil.
func (f *BuilderFactory) NewBuilder() (*Builder, error) {
	b, err := NewBuilder(f.cfg, f.scratchStore, f.metrics)
	if err != nil {
		return nil, err
	}
	return b, nil
}
