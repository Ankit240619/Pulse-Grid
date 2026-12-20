package main

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/twmb/franz-go/pkg/kgo"

	"pulsegrid/internal/chsink"
	"pulsegrid/internal/kafkax"
	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/watermark"
)

// Dependencies, as interfaces so the flush protocol is unit-testable.
type (
	bloom interface {
		MExists(ctx context.Context, ids []string) ([]bool, error)
		MAdd(ctx context.Context, ids []string) error
	}
	sink interface {
		Insert(ctx context.Context, rows []chsink.Row) error
	}
	kafka interface {
		ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
		CommitUncommittedOffsets(ctx context.Context) error
	}
)

// processor buffers records and flushes them in micro-batches.
//
// Flush protocol (order matters):
//  1. insert rows into ClickHouse            (retried until success)
//  2. forward late events to telemetry.late  (retried until success)
//  3. add every flushed event_id to Bloom    (best effort)
//  4. commit Kafka offsets
//
// A crash before step 4 replays the batch. If the crash was before step 3,
// the replay inserts duplicates that ReplacingMergeTree collapses at merge
// time. That is the bounded at-least-once window, documented and accepted.
// Adding to Bloom before step 1 would instead drop the replayed events,
// which were never stored: data loss.
type processor struct {
	log      *slog.Logger
	bloom    bloom
	sink     sink
	kafka    kafka
	wm       *watermark.Tracker // nil in late-backfill mode
	isLate   bool               // late-backfill mode: rows are flagged is_late=1
	maxRows  int
	maxDelay time.Duration
	now      func() time.Time

	mu         sync.Mutex
	rows       []chsink.Row
	late       []*kgo.Record
	pending    map[string]struct{} // event_ids buffered since the last flush
	firstAt    time.Time           // when the oldest buffered record arrived
	lagByPart  map[int32]int64
	retryDelay time.Duration
}

func newProcessor(log *slog.Logger, b bloom, s sink, k kafka, wm *watermark.Tracker, isLate bool, maxRows int, maxDelay time.Duration) *processor {
	return &processor{
		log: log, bloom: b, sink: s, kafka: k, wm: wm, isLate: isLate,
		maxRows: maxRows, maxDelay: maxDelay, now: time.Now,
		pending: make(map[string]struct{}), lagByPart: make(map[int32]int64),
		retryDelay: time.Second,
	}
}

type decoded struct {
	rec *kgo.Record
	ev  *pb.DeviceMetricEvent
	id  uuid.UUID
}

// handle dedups, classifies and buffers one poll's records.
func (p *processor) handle(ctx context.Context, recs []*kgo.Record) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	batch := make([]decoded, 0, len(recs))
	ids := make([]string, 0, len(recs))
	for _, r := range recs {
		ev := &pb.DeviceMetricEvent{}
		if _, err := kafkax.DecodeEvent(r.Value, ev); err != nil {
			recordsTotal.WithLabelValues("decode_error").Inc()
			continue
		}
		id, err := uuid.Parse(ev.GetEventId())
		if err != nil {
			recordsTotal.WithLabelValues("decode_error").Inc()
			continue
		}
		batch = append(batch, decoded{r, ev, id})
		ids = append(ids, ev.GetEventId())
	}

	// Late-backfill input was already deduplicated by the main processor.
	var seen []bool
	if !p.isLate {
		var err error
		if seen, err = p.bloom.MExists(ctx, ids); err != nil {
			// Fail open: let duplicates through to ReplacingMergeTree rather
			// than stall ingestion on a Redis outage.
			bloomErrors.Inc()
			p.log.Warn("bloom lookup failed; passing records through", "err", err)
			seen = make([]bool, len(ids))
		}
	}

	for i, d := range batch {
		id := d.ev.GetEventId()
		if _, dup := p.pending[id]; dup || (seen != nil && seen[i]) {
			recordsTotal.WithLabelValues("duplicate").Inc()
			continue
		}
		if len(p.pending) == 0 {
			p.firstAt = p.now()
		}
		p.pending[id] = struct{}{}

		if p.wm != nil && p.wm.Observe(d.rec.Partition, d.ev.GetEventTimestampMs()) {
			p.late = append(p.late, &kgo.Record{
				Topic:   kafkax.TopicLate,
				Key:     d.rec.Key,
				Value:   d.rec.Value,
				Headers: []kgo.RecordHeader{{Key: "watermark", Value: []byte(p.wm.Watermark(d.rec.Partition).UTC().Format(time.RFC3339))}},
			})
			recordsTotal.WithLabelValues("late").Inc()
			continue
		}
		p.rows = append(p.rows, chsink.Row{EventID: d.id, Event: d.ev, IsLate: p.isLate})
	}
	return nil
}

// due reports whether the buffer should be flushed now.
func (p *processor) due() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	n := len(p.pending)
	return n >= p.maxRows || (n > 0 && p.now().Sub(p.firstAt) >= p.maxDelay)
}

// nextDeadline is when the current buffer must be flushed by time.
func (p *processor) nextDeadline() time.Time {
	p.mu.Lock()
	defer p.mu.Unlock()
	if len(p.pending) == 0 {
		return p.now().Add(p.maxDelay)
	}
	return p.firstAt.Add(p.maxDelay)
}

// flush runs the flush protocol. It only returns an error if ctx ends.
func (p *processor) flush(ctx context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	start := p.now()

	if err := p.retry(ctx, "clickhouse insert", func() error { return p.sink.Insert(ctx, p.rows) }); err != nil {
		return err
	}
	if len(p.late) > 0 {
		if err := p.retry(ctx, "late produce", func() error { return p.kafka.ProduceSync(ctx, p.late...).FirstErr() }); err != nil {
			return err
		}
	}

	ids := make([]string, 0, len(p.pending))
	for id := range p.pending {
		ids = append(ids, id)
	}
	if !p.isLate {
		if err := p.bloom.MAdd(ctx, ids); err != nil {
			bloomErrors.Inc()
			p.log.Warn("bloom add failed; replayed duplicates will rely on ReplacingMergeTree", "err", err)
		}
	}

	if err := p.retry(ctx, "offset commit", func() error { return p.kafka.CommitUncommittedOffsets(ctx) }); err != nil {
		return err
	}

	if n := len(p.rows); n > 0 {
		flushRows.Observe(float64(n))
		recordsTotal.WithLabelValues("inserted").Add(float64(n))
	}
	if n := len(p.pending); n > 0 {
		flushDuration.Observe(p.now().Sub(start).Seconds())
	}
	p.rows = p.rows[:0]
	p.late = p.late[:0]
	clear(p.pending)
	return nil
}

// retry calls fn until it succeeds or ctx is done, with capped backoff.
func (p *processor) retry(ctx context.Context, what string, fn func() error) error {
	delay := p.retryDelay
	for {
		err := fn()
		if err == nil {
			return nil
		}
		flushErrors.WithLabelValues(what).Inc()
		p.log.Error("flush step failed; retrying", "step", what, "err", err, "in", delay)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(delay):
		}
		delay = min(delay*2, 30*time.Second)
	}
}

// observeLag records per-partition consumer lag from a fetch.
func (p *processor) observeLag(fetches kgo.Fetches) {
	fetches.EachPartition(func(fp kgo.FetchTopicPartition) {
		if n := len(fp.Records); n > 0 {
			lag := fp.HighWatermark - (fp.Records[n-1].Offset + 1)
			consumerLag.WithLabelValues(fp.Topic, itoa(fp.Partition)).Set(float64(max(lag, 0)))
		}
	})
}
