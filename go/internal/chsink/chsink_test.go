package chsink

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/google/uuid"

	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/testenv"
)

// Integration test: the insert column mapping must match the ClickHouse
// schema, and the materialized views must pick the rows up.
func TestInsertFeedsMaterializedViews(t *testing.T) {
	ctx := context.Background()
	s, err := Open(ctx, testenv.Getenv("CLICKHOUSE_ADDR", "localhost:19000"), "pulsegrid", "pulsegrid", "pulsegrid")
	if err != nil {
		testenv.Unavailable(t, "clickhouse unavailable: %v", err)
	}
	t.Cleanup(func() { _ = s.Close() }) // registered first, so it runs after the delete below

	osVersion := "go-it-" + uuid.NewString()[:8]
	t.Cleanup(func() {
		for _, table := range []string{"telemetry_raw", "metrics_5m", "device_metrics_5m"} {
			q := fmt.Sprintf("ALTER TABLE pulsegrid.%s DELETE WHERE os_version = '%s' SETTINGS mutations_sync = 2", table, osVersion)
			if err := s.conn.Exec(ctx, q); err != nil {
				t.Errorf("cleanup %s: %v", table, err)
			}
		}
	})

	ts := time.Now().UTC().Truncate(time.Minute)
	ev := func(device string, battery float64, late bool) Row {
		return Row{
			EventID: uuid.New(),
			IsLate:  late,
			Event: &pb.DeviceMetricEvent{
				DeviceId: device, DeviceModel: "Phone16", OsVersion: osVersion, AppVersion: "4.12.1",
				Region: "us-east", EventTimestampMs: ts.UnixMilli(), BatteryDrainPctHr: battery,
				CpuWakeupsMin: 30, ColdLaunchMs: 450, UiHangCount: 1, ThermalState: 2,
			},
		}
	}
	rows := []Row{ev("d1", 4, false), ev("d1", 6, false), ev("d2", 8, true)}
	if err := s.Insert(ctx, rows); err != nil {
		t.Fatalf("insert: %v", err)
	}

	var raw, late uint64
	var thermal uint8
	if err := s.conn.QueryRow(ctx, `SELECT count(), countIf(is_late = 1), max(thermal_state)
		FROM pulsegrid.telemetry_raw WHERE os_version = ?`, osVersion).Scan(&raw, &late, &thermal); err != nil {
		t.Fatal(err)
	}
	if raw != 3 || late != 1 || thermal != 2 {
		t.Fatalf("raw=%d late=%d thermal=%d", raw, late, thermal)
	}

	var events uint64
	var devices uint64
	if err := s.conn.QueryRow(ctx, `SELECT sum(events), uniqMerge(devices)
		FROM pulsegrid.metrics_5m WHERE os_version = ?`, osVersion).Scan(&events, &devices); err != nil {
		t.Fatal(err)
	}
	if events != 3 || devices != 2 {
		t.Fatalf("metrics_5m: events=%d devices=%d", events, devices)
	}

	var d1Mean float64
	if err := s.conn.QueryRow(ctx, `SELECT sum(battery_drain_pct_hr_sum) / sum(n)
		FROM pulsegrid.device_metrics_5m WHERE os_version = ? AND device_id = 'd1'`, osVersion).Scan(&d1Mean); err != nil {
		t.Fatal(err)
	}
	if d1Mean != 5 {
		t.Fatalf("device_metrics_5m mean for d1 = %v, want 5", d1Mean)
	}
}
