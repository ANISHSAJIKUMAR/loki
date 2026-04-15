package worker

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/grafana/loki/v3/pkg/engine/internal/executor"
	iterv2 "github.com/grafana/loki/v3/pkg/iter/v2"
	"github.com/grafana/loki/v3/pkg/storage/chunk/cache"
	"github.com/grafana/loki/v3/pkg/xcap"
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
	logger    log.Logger
	stats     executor.CacheStats

	// iteration state (valid after Open)
	next          func() (arrow.RecordBatch, error, bool)
	stop          func()
	fetchDuration time.Duration // total time spent in cache.Fetch calls

	// Accumulated across all fetch batches; flushed to xcap at EOF in Read.
	// Recorded in Read (not recordSeq) because the Open span's region is
	// already ended by the time the iter.Pull2 generator first runs.
	cachedRecords int64
	cachedRows    int64
	cachedHits    int64
	cachedMisses  int64
	cachedBytes   int64
}

func (p *cachedPipeline) Open(ctx context.Context) error {
	p.next, p.stop = iter.Pull2(p.recordSeq(ctx))
	return nil
}

// recordSeq yields individual records across all cache entries, fetching key
// batches and decoding entries lazily. Fetch and decode errors are surfaced
// as the second yield value.
//
// xcap stats (Hits, Misses, Bytes) are accumulated into struct fields here
// and flushed to the xcap region in Read at EOF, because iter.Pull2 does not
// start the generator until the first next() call — which happens in Read,
// after the Open span's region has already ended.
func (p *cachedPipeline) recordSeq(ctx context.Context) iter.Seq2[arrow.RecordBatch, error] {
	return func(yield func(arrow.RecordBatch, error) bool) {
		for batch := range iterv2.Batches(p.keys, p.batchSize) {
			fetchStart := time.Now()
			found, bufs, missing, err := p.cache.Fetch(ctx, batch)
			p.fetchDuration += time.Since(fetchStart)

			p.cachedHits += int64(len(found))
			p.cachedMisses += int64(len(missing))
			for _, buf := range bufs {
				p.cachedBytes += int64(len(buf))
			}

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
					if rec != nil {
						p.cachedRows += rec.NumRows()
						p.cachedRecords++
					}
					if !yield(rec, err) {
						return
					}
				}
			}
		}
	}
}

func (p *cachedPipeline) Read(ctx context.Context) (arrow.RecordBatch, error) {
	rec, err, ok := p.next()
	if !ok {
		region := xcap.RegionFromContext(ctx)
		region.Record(p.stats.Hits.Observe(p.cachedHits))
		region.Record(p.stats.Misses.Observe(p.cachedMisses))
		region.Record(p.stats.Bytes.Observe(p.cachedBytes))
		region.Record(p.stats.Batches.Observe(p.cachedRecords))
		region.Record(p.stats.Rows.Observe(p.cachedRows))
		level.Debug(p.logger).Log("msg", "cached pipeline exhausted", "fetch_duration", p.fetchDuration)
		return nil, executor.EOF
	}
	return rec, err
}

func (p *cachedPipeline) Close() {
	if p.stop != nil {
		p.stop()
	}
}