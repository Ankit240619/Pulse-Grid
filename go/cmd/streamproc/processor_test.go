package main

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"

	"pulsegrid/internal/chsink"
	"pulsegrid/internal/kafkax"
	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/watermark"
)

// --- fakes ------------------------------------------------------------------

type memBloom struct {
	set   map[string]bool
	calls []string // operation log shared with the other fakes
	log   *[]string
}

func (b *memBloom) MExists(_ context.Context, ids []string) ([]bool, error) {
	out := make([]bool, len(ids))
	for i, id := range ids {
		out[i] = b.set[id]
	}
	return out, nil
}

func (b *memBloom) MAdd(_ context.Context, ids []string) error {
	*b.log = append(*b.log, "bloom")
	for _, id := range ids {
		b.set[id] = true
	}
	return nil
}

type memSink struct {
	rows  []chsink.Row
	fails int // fail this many times before succeeding
	log   *[]string
}

func (s *memSink) Insert(_ context.Context, rows []chsink.Row) error {
	if s.fails > 0 {
		s.fails--
		*s.log = append(*s.log, "insert-failed")
		return errors.New("clickhouse down")
	}
	*s.log = append(*s.log, "insert")
	s.rows = append(s.rows, rows...)
	return nil
}

type memKafka struct {
	produced []*kgo.Record
	commits  int
	log      *[]string
}

func (k *memKafka) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	*k.log = append(*k.log, "produce")
	k.produced = append(k.produced, rs...)
	return kgo.ProduceResults{}
}

func (k *memKafka) CommitUncommittedOffsets(context.Context) error {
	*k.log = append(*k.log, "commit")
	k.commits++
	return nil
}

// --- helpers ----------------------------------------------------------------

var t0 = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func rec(t *testing.T, id string, ts time.Time) *kgo.Record {
	t.Helper()
	ev := &pb.DeviceMetricEvent{EventId: id, DeviceId: "dev-1", EventTimestampMs: ts.UnixMilli()}
	v, err := kafkax.AppendEncodeEvent(nil, 1, ev)
	if err != nil {
		t.Fatal(err)
	}
	return &kgo.Record{Topic: kafkax.TopicRaw, Partition: 0, Key: []byte("dev-1"), Value: v}
}

func setup(isLate bool) (*processor, *memBloom, *memSink, *memKafka, *[]string) {
	ops := &[]string{}
	b := &memBloom{set: map[string]bool{}, log: ops}
	s := &memSink{log: ops}
	k := &memKafka{log: ops}
	var wm *watermark.Tracker
	if !isLate {
		wm = watermark.New(15 * time.Minute)
	}
	p := newProcessor(slog.New(slog.NewTextHandler(io.Discard, nil)), b, s, k, wm, isLate, 10_000, 5*time.Second)
	p.now = func() time.Time { return t0 }
	p.retryDelay = time.Millisecond
	return p, b, s, k, ops
}

const (
	idA = "7f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d11"
	idB = "8f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d12"
	idC = "9f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d13"
)

// --- tests ------------------------------------------------------------------

func TestDuplicatesWithinAndAcrossPolls(t *testing.T) {
	p, _, s, _, _ := setup(false)
	ctx := context.Background()

	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0), rec(t, idA, t0), rec(t, idB, t0)})
	if err := p.flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(s.rows) != 2 {
		t.Fatalf("in-poll duplicate not dropped: %d rows", len(s.rows))
	}

	// idA again in a later poll (a retry after a lost response): Bloom drops it.
	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0), rec(t, idC, t0)})
	_ = p.flush(ctx)
	if len(s.rows) != 3 || s.rows[2].Event.GetEventId() != idC {
		t.Fatalf("cross-poll duplicate not dropped: %d rows", len(s.rows))
	}
}

func TestLateEventsRoutedToLateTopic(t *testing.T) {
	p, b, s, k, _ := setup(false)
	ctx := context.Background()

	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0), rec(t, idB, t0.Add(-40*time.Minute))})
	_ = p.flush(ctx)

	if len(s.rows) != 1 || s.rows[0].Event.GetEventId() != idA {
		t.Fatalf("on-time event should be inserted, got %d rows", len(s.rows))
	}
	if len(k.produced) != 1 || k.produced[0].Topic != kafkax.TopicLate {
		t.Fatalf("late event should go to %s", kafkax.TopicLate)
	}
	if !b.set[idB] {
		t.Fatal("forwarded late event should be remembered by Bloom")
	}
}

func TestFlushOrderAndCrashSafety(t *testing.T) {
	p, b, s, k, ops := setup(false)
	s.fails = 2 // ClickHouse fails twice, then recovers
	ctx := context.Background()

	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0), rec(t, idB, t0.Add(-40*time.Minute))})
	if err := p.flush(ctx); err != nil {
		t.Fatal(err)
	}

	want := []string{"insert-failed", "insert-failed", "insert", "produce", "bloom", "commit"}
	if len(*ops) != len(want) {
		t.Fatalf("ops = %v, want %v", *ops, want)
	}
	for i := range want {
		if (*ops)[i] != want[i] {
			t.Fatalf("ops = %v, want %v", *ops, want)
		}
	}
	if k.commits != 1 || !b.set[idA] {
		t.Fatal("commit/bloom missing after successful flush")
	}
}

func TestNoCommitOrBloomWhenInsertNeverSucceeds(t *testing.T) {
	p, b, _, k, _ := setup(false)
	p.sink.(*memSink).fails = 1 << 30
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()

	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0)})
	if err := p.flush(ctx); err == nil {
		t.Fatal("flush should fail when the context ends during retries")
	}
	// A restart replays idA; it must NOT be in Bloom or it would be dropped.
	if b.set[idA] || k.commits != 0 {
		t.Fatalf("crash safety violated: bloom=%v commits=%d", b.set[idA], k.commits)
	}
}

func TestLateBackfillModeFlagsRowsAndSkipsBloom(t *testing.T) {
	p, b, s, _, _ := setup(true)
	ctx := context.Background()
	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0.Add(-50*time.Minute))})
	_ = p.flush(ctx)
	if len(s.rows) != 1 || !s.rows[0].IsLate {
		t.Fatal("late-backfill rows must be inserted with is_late")
	}
	if len(b.set) != 0 {
		t.Fatal("late-backfill must not touch Bloom")
	}
}

func TestDue(t *testing.T) {
	p, _, _, _, _ := setup(false)
	ctx := context.Background()
	if p.due() {
		t.Fatal("empty buffer is never due")
	}
	_ = p.handle(ctx, []*kgo.Record{rec(t, idA, t0)})
	if p.due() {
		t.Fatal("not due before max delay")
	}
	p.now = func() time.Time { return t0.Add(5 * time.Second) }
	if !p.due() {
		t.Fatal("due after max delay")
	}
	p.maxRows = 1
	p.now = func() time.Time { return t0 }
	if !p.due() {
		t.Fatal("due at max rows")
	}
}
