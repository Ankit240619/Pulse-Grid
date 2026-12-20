// Command streamproc consumes telemetry and writes it to ClickHouse in
// micro-batches.
//
// MODE=main (default): consume telemetry.raw, drop retry duplicates (Redis
// Bloom, 1h window), send events behind the 15-minute event-time watermark to
// telemetry.late, and insert the rest.
//
// MODE=late-backfill: consume telemetry.late and insert with is_late=1, so
// rollups for past buckets still become complete. The regression engine only
// analyzes windows older than the watermark, so late inserts never change a
// window while it is being tested.
package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"pulsegrid/internal/chsink"
	"pulsegrid/internal/config"
	"pulsegrid/internal/dedup"
	"pulsegrid/internal/kafkax"
	"pulsegrid/internal/metrics"
	"pulsegrid/internal/watermark"
)

var (
	recordsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "pulsegrid_streamproc_records_total",
		Help: "Records processed, by outcome (inserted, duplicate, late, decode_error).",
	}, []string{"result"})
	flushRows = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "pulsegrid_streamproc_flush_rows",
		Help:    "Rows per ClickHouse insert.",
		Buckets: prometheus.ExponentialBuckets(100, 2, 9),
	})
	flushDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "pulsegrid_streamproc_flush_duration_seconds",
		Help:    "Time to run the full flush protocol.",
		Buckets: prometheus.DefBuckets,
	})
	flushErrors = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "pulsegrid_streamproc_flush_errors_total",
		Help: "Failed flush steps (each is retried).",
	}, []string{"step"})
	bloomErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsegrid_streamproc_bloom_errors_total",
		Help: "Redis Bloom failures (processing continued).",
	})
	consumerLag = promauto.NewGaugeVec(prometheus.GaugeOpts{
		Name: "pulsegrid_streamproc_consumer_lag",
		Help: "Records behind the partition high watermark.",
	}, []string{"topic", "partition"})
)

func itoa(p int32) string { return strconv.Itoa(int(p)) }

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil && !errors.Is(err, context.Canceled) {
		log.Error("streamproc exited", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		mode     = config.String("MODE", "main")
		brokers  = config.List("KAFKA_BROKERS", []string{"localhost:19092"})
		maxRows  = config.Int("FLUSH_MAX_ROWS", 10_000)
		maxDelay = config.Duration("FLUSH_MAX_DELAY", 5*time.Second)
		lateness = config.Duration("ALLOWED_LATENESS", 15*time.Minute)
	)
	isLate := mode == "late-backfill"
	topic, group := kafkax.TopicRaw, "streamproc"
	if isLate {
		topic, group = kafkax.TopicLate, "streamproc-late"
	}
	log = log.With("mode", mode)

	sink, err := chsink.Open(ctx,
		config.String("CLICKHOUSE_ADDR", "localhost:19000"),
		config.String("CLICKHOUSE_DB", "pulsegrid"),
		config.String("CLICKHOUSE_USER", "pulsegrid"),
		config.String("CLICKHOUSE_PASSWORD", "pulsegrid"))
	if err != nil {
		return err
	}
	defer sink.Close()

	rdb := redis.NewClient(&redis.Options{Addr: config.String("REDIS_ADDR", "localhost:16379")})
	defer rdb.Close()
	bf := dedup.New(rdb, dedup.Options{
		Prefix:    "dedup:bf:",
		Bucket:    10 * time.Minute,
		Window:    config.Duration("DEDUP_WINDOW", time.Hour),
		ErrorRate: config.Float("DEDUP_ERROR_RATE", 0.001),
		Capacity:  int64(config.Int("DEDUP_BUCKET_CAPACITY", 4_000_000)),
	})

	var wm *watermark.Tracker
	if !isLate {
		wm = watermark.New(lateness)
	}

	// The revoke callback flushes everything buffered and commits, so a
	// partition is never handed to another member with uncommitted work.
	var proc *processor
	opts := append(kafkax.ProducerOpts(brokers),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.FetchMaxWait(500*time.Millisecond),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, revoked map[string][]int32) {
			if err := proc.flush(ctx); err != nil {
				log.Error("flush on revoke failed", "err", err)
			}
			if wm != nil {
				wm.Forget(revoked[topic])
			}
		}),
	)
	kcl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	proc = newProcessor(log, bf, sink, kcl, wm, isLate, maxRows, maxDelay)

	metrics.Serve(config.String("METRICS_ADDR", ":9100"), log)
	log.Info("consuming", "topic", topic, "group", group, "flush_rows", maxRows, "flush_delay", maxDelay)

	defer func() {
		// Final flush and commit before leaving the group.
		fctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if err := proc.flush(fctx); err != nil {
			log.Error("final flush failed", "err", err)
		}
		kcl.Close()
	}()

	for {
		pollCtx, cancel := context.WithDeadline(ctx, proc.nextDeadline())
		fetches := kcl.PollRecords(pollCtx, maxRows)
		cancel()
		if ctx.Err() != nil {
			kcl.AllowRebalance()
			return ctx.Err()
		}
		fetches.EachError(func(t string, p int32, err error) {
			if !errors.Is(err, context.DeadlineExceeded) {
				log.Warn("fetch error", "topic", t, "partition", p, "err", err)
			}
		})
		proc.observeLag(fetches)

		if err := proc.handle(ctx, fetches.Records()); err != nil {
			kcl.AllowRebalance()
			return err
		}
		if proc.due() {
			if err := proc.flush(ctx); err != nil {
				kcl.AllowRebalance()
				return err
			}
		}
		kcl.AllowRebalance()
	}
}
