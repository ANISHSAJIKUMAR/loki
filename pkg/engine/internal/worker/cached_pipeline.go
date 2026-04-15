package worker

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/grafana/loki/v3/pkg/engine/internal/executor"
	iterv2 "github.com/grafana/loki/v3/pkg/iter/v2"
	"github.com/grafana/loki/v3/pkg/storage/chunk/cache"
)

var cachedSourceKeyMissesTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "loki_engine_worker_cached_source_key_misses_total",
	Help: "Total number of cache keys the scheduler expected to be present but were missing at execution time.",
})

// cachedPipeline is an [executor.Pipeline] that reads records from a cache
// backend. Records are fetched lazily in batches on each [Read] call.
// No goroutines are spawned; the caller's goroutine drives all I/O.
type cachedPipeline struct {
	cache     cache.Cache
	keys      []string // pre-hashed cache keys
	batchSize int      // max keys per Fetch call; 0 = fetch all at once

	// iteration state (valid after Open)
	next func() (arrow.RecordBatch, error, bool)
	stop func()
}

func (p *cachedPipeline) Open(ctx context.Context) error {
	p.next, p.stop = iter.Pull2(p.recordSeq(ctx))
	return nil
}

// recordSeq yields individual records across all cache entries, fetching key
// batches and decoding entries lazily. Fetch and decode errors are surfaced
// as the second yield value.
func (p *cachedPipeline) recordSeq(ctx context.Context) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for batch := range iterv2.Batches(p.keys, p.batchSize) {
			_, bufs, missing, err := p.cache.Fetch(ctx, batch)
			if err != nil {
				yield(nil, fmt.Errorf("cached pipeline: fetch failed: %w", err))
				return
			}
			if len(missing) > 0 {
				cachedSourceKeyMissesTotal.Add(float64(len(missing)))
				yield(nil, fmt.Errorf("cached pipeline: %d key(s) missing from cache; child task was eliminated and cannot provide data", len(missing)))
				return
			}
			for _, buf := range bufs {
				dec, err := executor.NewCacheEntryDecoder(buf)
				if err != nil {
					yield(nil, fmt.Errorf("cached pipeline: decode failed: %w", err))
					return
				}
				for {
					rec, err := dec.Next()
					if errors.Is(err, executor.EOF) {
						break // decoder exhausted; move to next buf
					}
					if !yield(rec, err) {
						return
					}
				}
			}
		}
	}
}

func (p *cachedPipeline) Read(_ context.Context) (arrow.RecordBatch, error) {
	rec, err, ok := p.next()
	if !ok {
		return nil, executor.EOF
	}
	return rec, err
}

func (p *cachedPipeline) Close() {
	if p.stop != nil {
		p.stop()
	}
}
