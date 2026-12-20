// Package watermark tracks per-partition event-time watermarks.
//
// The watermark of a partition is the highest event time seen minus the
// allowed lateness. An event older than its partition's watermark is late.
// Event time comes from devices, so the gateway rejects timestamps more than
// 5 minutes in the future; otherwise one skewed clock could push the
// watermark ahead and make the whole partition look late.
package watermark

import "time"

// Tracker holds the max event time per partition.
type Tracker struct {
	lateness time.Duration
	maxMs    map[int32]int64
}

// New returns a tracker with the given allowed lateness.
func New(lateness time.Duration) *Tracker {
	return &Tracker{lateness: lateness, maxMs: make(map[int32]int64)}
}

// Observe records eventMs on partition p and reports whether it is late
// (older than the partition's watermark before this event).
func (t *Tracker) Observe(p int32, eventMs int64) bool {
	m, seen := t.maxMs[p]
	late := seen && eventMs < m-t.lateness.Milliseconds()
	if !seen || eventMs > m {
		t.maxMs[p] = eventMs
	}
	return late
}

// Watermark returns the current watermark of p (zero time if unseen).
func (t *Tracker) Watermark(p int32) time.Time {
	m, ok := t.maxMs[p]
	if !ok {
		return time.Time{}
	}
	return time.UnixMilli(m - t.lateness.Milliseconds())
}

// Forget drops state for revoked partitions; it is rebuilt from new data.
func (t *Tracker) Forget(partitions []int32) {
	for _, p := range partitions {
		delete(t.maxMs, p)
	}
}
