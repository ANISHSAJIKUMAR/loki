package worker

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/go-kit/log"
	"github.com/go-kit/log/level"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"github.com/grafana/loki/v3/pkg/engine/internal/executor"
	"github.com/grafana/loki/v3/pkg/engine/internal/workflow"
	iterv2 "github.com/grafana/loki/v3/pkg/iter/v2"
	"github.com/grafana/loki/v3/pkg/xcap"
)

var cachedSourceKeyMissesTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "loki_engine_worker_cached_source_key_misses_total",
	Help: "Total number of cache keys the scheduler expected to be present but were missing at execution time.",
})

// drainCachedSources reads records from all cache entries in srcs and writes
// them to input. Fetch and decode errors are propagated via [nodeSource.Fail].
// When all entries are exhausted, the goroutine's reference on input is
// released with [nodeSource.Add](-1).
//
// drainCachedSources is intended to run in a separate goroutine. The caller
// must have already called input.Add(1) before spawning.
func drainCachedSources(ctx context.Context, input *nodeSource, srcs []*workflow.CachedSource, batchSize int, taskCaches executor.TaskCacheRegistry, logger log.Logger) {
	defer input.Add(-1)

	region := xcap.RegionFromContext(ctx)

	var (
		fetchDuration time.Duration
		totalHits     int64
		totalMisses   int64
		totalBatches  int64
		totalRows     int64
		totalBytes    int64
	)

	for _, cs := range srcs {
		c, stats, err := taskCaches.GetForType(cs.CacheName)
		if err != nil {
			input.Fail(fmt.Errorf("cached source %q unavailable: %w", cs.CacheName, err))
			return
		}

		for batch := range iterv2.Batches(cs.Keys, batchSize) {
			fetchStart := time.Now()
			_, bufs, missing, err := c.Fetch(ctx, batch)
			fetchDuration += time.Since(fetchStart)
			if err != nil {
				input.Fail(fmt.Errorf("cached source: fetch failed: %w", err))
				return
			}
			if len(missing) > 0 {
				cachedSourceKeyMissesTotal.Add(float64(len(missing)))
				totalMisses += int64(len(missing))
				region.Record(stats.Misses.Observe(int64(len(missing))))
				input.Fail(fmt.Errorf("cached source: %d key(s) missing from cache; child task was eliminated and cannot provide data", len(missing)))
				return
			}

			totalHits += int64(len(bufs))
			region.Record(stats.Hits.Observe(int64(len(bufs))))

			for _, buf := range bufs {
				totalBytes += int64(len(buf))
				region.Record(stats.Bytes.Observe(int64(len(buf))))

				dec, err := executor.NewCacheEntryDecoder(buf)
				if err != nil {
					input.Fail(fmt.Errorf("cached source: decode failed: %w", err))
					return
				}
				for {
					rec, err := dec.Next()
					if errors.Is(err, executor.EOF) {
						break
					}
					if err != nil {
						input.Fail(fmt.Errorf("cached source: decode failed: %w", err))
						return
					}
					if rec == nil {
						continue
					}
					totalBatches++
					totalRows += rec.NumRows()
					region.Record(stats.Batches.Observe(1))
					region.Record(stats.Rows.Observe(rec.NumRows()))
					if err := input.Write(ctx, rec); err != nil {
						// Context canceled or nodeSource closed — stop quietly.
						level.Debug(logger).Log("msg", "cached source write interrupted", "err", err)
						return
					}
				}
			}
		}
	}

	level.Debug(logger).Log(
		"msg", "cached sources exhausted",
		"fetch_duration", fetchDuration,
		"hits", totalHits,
		"misses", totalMisses,
		"batches", totalBatches,
		"rows", totalRows,
		"bytes", totalBytes,
	)
}
