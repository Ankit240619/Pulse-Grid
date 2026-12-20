// Package validate enforces the telemetry domain contract at the ingestion
// gateway. proto3 has no `required` fields and uint32 cannot be negative, so
// "missing" means empty/zero and a "negative latency" sent by a buggy client
// shows up as a huge wrapped-around uint32 (e.g. uint32(-1) = 4294967295).
// Both are caught here by presence checks and upper bounds.
package validate

import (
	"fmt"
	"math"
	"time"

	"github.com/google/uuid"

	pb "pulsegrid/internal/pb/pulsegrid/v1"
)

// Error describes why an event was rejected.
type Error struct {
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

func (e *Error) Error() string { return fmt.Sprintf("%s: %s", e.Field, e.Reason) }

// Bounds configures the accepted event-time window relative to receipt time.
type Bounds struct {
	MaxPast   time.Duration // older events are rejected (stale backlog)
	MaxFuture time.Duration // newer events are rejected (clock skew); this also stops a skewed device from pushing the stream watermark forward
}

// DefaultBounds accepts events from the last 7 days up to 5 minutes ahead.
var DefaultBounds = Bounds{MaxPast: 7 * 24 * time.Hour, MaxFuture: 5 * time.Minute}

// Domain limits for metric values.
const (
	maxStringLen    = 64
	maxBatteryDrain = 100.0   // % per hour
	maxCPUWakeups   = 10_000  // per minute
	maxColdLaunchMs = 120_000 // 2 minutes
	maxUIHangs      = 1_000
	maxThermalState = 3
)

// Event validates one event received at time now.
func Event(ev *pb.DeviceMetricEvent, now time.Time, b Bounds) *Error {
	if ev == nil {
		return &Error{"event", "missing"}
	}
	if ev.GetEventId() == "" {
		return &Error{"event_id", "missing"}
	}
	if _, err := uuid.Parse(ev.GetEventId()); err != nil {
		return &Error{"event_id", "not a UUID"}
	}
	for _, f := range [...]struct{ name, v string }{
		{"device_id", ev.GetDeviceId()},
		{"device_model", ev.GetDeviceModel()},
		{"os_version", ev.GetOsVersion()},
		{"app_version", ev.GetAppVersion()},
		{"region", ev.GetRegion()},
	} {
		if f.v == "" {
			return &Error{f.name, "missing"}
		}
		if len(f.v) > maxStringLen {
			return &Error{f.name, "too long"}
		}
	}

	ts := ev.GetEventTimestampMs()
	if ts <= 0 {
		return &Error{"event_timestamp_ms", "missing"}
	}
	t := time.UnixMilli(ts)
	if t.Before(now.Add(-b.MaxPast)) {
		return &Error{"event_timestamp_ms", "too far in the past"}
	}
	if t.After(now.Add(b.MaxFuture)) {
		return &Error{"event_timestamp_ms", "in the future"}
	}

	bd := ev.GetBatteryDrainPctHr()
	if math.IsNaN(bd) || math.IsInf(bd, 0) {
		return &Error{"battery_drain_pct_hr", "not finite"}
	}
	if bd < 0 {
		return &Error{"battery_drain_pct_hr", "negative"}
	}
	if bd > maxBatteryDrain {
		return &Error{"battery_drain_pct_hr", "out of range"}
	}
	if ev.GetCpuWakeupsMin() > maxCPUWakeups {
		return &Error{"cpu_wakeups_min", "out of range"}
	}
	if ev.GetColdLaunchMs() > maxColdLaunchMs {
		return &Error{"cold_launch_ms", "out of range (negative value wrapped?)"}
	}
	if ev.GetUiHangCount() > maxUIHangs {
		return &Error{"ui_hang_count", "out of range"}
	}
	if ev.GetThermalState() > maxThermalState {
		return &Error{"thermal_state", "out of range"}
	}
	return nil
}
