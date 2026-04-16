package consumer

import (
	"fmt"
	"time"

	"github.com/grafana/loki/v3/pkg/dataobj/consumer/logsobj"
	"github.com/grafana/loki/v3/pkg/dataobj/metastore"
	"github.com/grafana/loki/v3/pkg/logproto"
)

type builderFactory interface {
	NewBuilder() (*logsobj.Builder, error)
}

type TOCAlignedBuilderGroup struct {
	builders       map[time.Time]builder
	builderFactory builderFactory
}

func NewTOCAlignedBuilderGroup(builderFactory builderFactory) *TOCAlignedBuilderGroup {
	return &TOCAlignedBuilderGroup{
		builders:       make(map[time.Time]builder),
		builderFactory: builderFactory,
	}
}

var _ builderGroup = (*TOCAlignedBuilderGroup)(nil)

func (g *TOCAlignedBuilderGroup) Append(tenant string, stream logproto.Stream, recTime time.Time) error {
	// [stream] might contain entries for multiple time windows => we need to split them to multiple streams, where
	// each one only contains the entries for a single time window
	streamsByTimeWindows := make(map[time.Time]logproto.Stream, 1)
	for _, e := range stream.Entries {
		w := e.Timestamp.UTC().Truncate(metastore.TOCWindowSize)
		if _, ok := streamsByTimeWindows[w]; !ok {
			streamsByTimeWindows[w] = logproto.Stream{
				Labels: stream.Labels,
			}
		}
		windowedStream := streamsByTimeWindows[w]
		windowedStream.Entries = append(windowedStream.Entries, e)
		streamsByTimeWindows[w] = windowedStream
	}

	for w, stream := range streamsByTimeWindows {
		if _, ok := g.builders[w]; !ok {
			b, err := g.builderFactory.NewBuilder()
			if err != nil {
				return fmt.Errorf("error creating logsobs builder: %w", err)
			}
			g.builders[w] = b
		}
		err := g.builders[w].Append(tenant, stream, recTime)
		if err != nil {
			return fmt.Errorf("append for window %s: %w", w.Format(time.RFC3339), err)
		}
	}

	return nil
}

func (g *TOCAlignedBuilderGroup) GetEstimatedSize() int {
	size := 0
	for _, b := range g.builders {
		size += b.GetEstimatedSize()
	}
	return size
}

func (g *TOCAlignedBuilderGroup) Reset() {
	clear(g.builders)
}

func (g *TOCAlignedBuilderGroup) GetBuilders() []builder {
	result := make([]builder, 0, len(g.builders))
	for _, b := range g.builders {
		result = append(result, b)
	}
	return result
}
