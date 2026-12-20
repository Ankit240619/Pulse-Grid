package validate

import (
	"math"
	"testing"
	"time"

	pb "pulsegrid/internal/pb/pulsegrid/v1"
)

var now = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func good() *pb.DeviceMetricEvent {
	return &pb.DeviceMetricEvent{
		EventId:           "7f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d11",
		DeviceId:          "dev-000001",
		DeviceModel:       "Phone16-Pro",
		OsVersion:         "18.2.0",
		AppVersion:        "4.12.1",
		Region:            "us-east",
		EventTimestampMs:  now.Add(-time.Minute).UnixMilli(),
		BatteryDrainPctHr: 4.2,
		CpuWakeupsMin:     30,
		ColdLaunchMs:      450,
		UiHangCount:       0,
		ThermalState:      1,
	}
}

func TestEvent(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(*pb.DeviceMetricEvent)
		field  string // "" = valid
	}{
		{"valid", func(*pb.DeviceMetricEvent) {}, ""},
		{"late but within 7d is valid", func(e *pb.DeviceMetricEvent) { e.EventTimestampMs = now.Add(-59 * time.Minute).UnixMilli() }, ""},
		{"missing event_id", func(e *pb.DeviceMetricEvent) { e.EventId = "" }, "event_id"},
		{"bad uuid", func(e *pb.DeviceMetricEvent) { e.EventId = "not-a-uuid" }, "event_id"},
		{"missing device_id", func(e *pb.DeviceMetricEvent) { e.DeviceId = "" }, "device_id"},
		{"missing model", func(e *pb.DeviceMetricEvent) { e.DeviceModel = "" }, "device_model"},
		{"missing os", func(e *pb.DeviceMetricEvent) { e.OsVersion = "" }, "os_version"},
		{"missing app", func(e *pb.DeviceMetricEvent) { e.AppVersion = "" }, "app_version"},
		{"missing region", func(e *pb.DeviceMetricEvent) { e.Region = "" }, "region"},
		{"oversized string", func(e *pb.DeviceMetricEvent) { e.Region = string(make([]byte, 65)) }, "region"},
		{"missing timestamp", func(e *pb.DeviceMetricEvent) { e.EventTimestampMs = 0 }, "event_timestamp_ms"},
		{"future timestamp", func(e *pb.DeviceMetricEvent) { e.EventTimestampMs = now.Add(2 * time.Hour).UnixMilli() }, "event_timestamp_ms"},
		{"ancient timestamp", func(e *pb.DeviceMetricEvent) { e.EventTimestampMs = now.Add(-8 * 24 * time.Hour).UnixMilli() }, "event_timestamp_ms"},
		{"negative battery", func(e *pb.DeviceMetricEvent) { e.BatteryDrainPctHr = -1 }, "battery_drain_pct_hr"},
		{"NaN battery", func(e *pb.DeviceMetricEvent) { e.BatteryDrainPctHr = math.NaN() }, "battery_drain_pct_hr"},
		{"huge battery", func(e *pb.DeviceMetricEvent) { e.BatteryDrainPctHr = 250 }, "battery_drain_pct_hr"},
		{"wrapped negative latency", func(e *pb.DeviceMetricEvent) { e.ColdLaunchMs = math.MaxUint32 }, "cold_launch_ms"},
		{"too many wakeups", func(e *pb.DeviceMetricEvent) { e.CpuWakeupsMin = 10_001 }, "cpu_wakeups_min"},
		{"too many hangs", func(e *pb.DeviceMetricEvent) { e.UiHangCount = 5000 }, "ui_hang_count"},
		{"bad thermal", func(e *pb.DeviceMetricEvent) { e.ThermalState = 9 }, "thermal_state"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ev := good()
			tt.mutate(ev)
			err := Event(ev, now, DefaultBounds)
			switch {
			case tt.field == "" && err != nil:
				t.Fatalf("expected valid, got %v", err)
			case tt.field != "" && err == nil:
				t.Fatalf("expected rejection on %s, got valid", tt.field)
			case tt.field != "" && err.Field != tt.field:
				t.Fatalf("expected field %s, got %v", tt.field, err)
			}
		})
	}
}

func TestNilEvent(t *testing.T) {
	if Event(nil, now, DefaultBounds) == nil {
		t.Fatal("nil event must be rejected")
	}
}
