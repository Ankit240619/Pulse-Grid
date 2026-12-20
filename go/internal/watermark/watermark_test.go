package watermark

import (
	"testing"
	"time"
)

func TestObserve(t *testing.T) {
	tr := New(15 * time.Minute)
	base := time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)
	ms := func(d time.Duration) int64 { return base.Add(d).UnixMilli() }

	if tr.Observe(0, ms(0)) {
		t.Fatal("first event cannot be late")
	}
	if tr.Observe(0, ms(-14*time.Minute)) {
		t.Fatal("14 min behind max is within tolerance")
	}
	if !tr.Observe(0, ms(-16*time.Minute)) {
		t.Fatal("16 min behind max is late")
	}
	if tr.Observe(1, ms(-40*time.Minute)) {
		t.Fatal("partitions are independent")
	}
	tr.Observe(0, ms(10*time.Minute)) // advance
	if !tr.Observe(0, ms(-6*time.Minute)) {
		t.Fatal("watermark should have advanced")
	}
	if got, want := tr.Watermark(0), base.Add(-5*time.Minute); !got.Equal(want) {
		t.Fatalf("watermark %v want %v", got, want)
	}
	tr.Forget([]int32{0})
	if !tr.Watermark(0).IsZero() {
		t.Fatal("forgotten partition should reset")
	}
}
