// Package chsink batch-inserts telemetry rows into ClickHouse.
package chsink

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"

	pb "pulsegrid/internal/pb/pulsegrid/v1"
)

// Row is one telemetry_raw row.
type Row struct {
	EventID uuid.UUID
	Event   *pb.DeviceMetricEvent
	IsLate  bool
}

// Sink writes rows to pulsegrid.telemetry_raw with the native protocol.
type Sink struct {
	conn driver.Conn
}

// Open connects to ClickHouse.
func Open(ctx context.Context, addr, database, user, password string) (*Sink, error) {
	conn, err := clickhouse.Open(&clickhouse.Options{
		Addr:        []string{addr},
		Auth:        clickhouse.Auth{Database: database, Username: user, Password: password},
		Compression: &clickhouse.Compression{Method: clickhouse.CompressionLZ4},
		DialTimeout: 10 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	if err := conn.Ping(ctx); err != nil {
		return nil, fmt.Errorf("clickhouse ping: %w", err)
	}
	return &Sink{conn: conn}, nil
}

// Close closes the connection.
func (s *Sink) Close() error { return s.conn.Close() }

const insert = `INSERT INTO pulsegrid.telemetry_raw (
	event_id, device_id, device_model, os_version, app_version, region, event_time,
	battery_drain_pct_hr, cpu_wakeups_min, cold_launch_ms, ui_hang_count, thermal_state, is_late)`

// Insert writes rows as one INSERT (one part per partition touched).
func (s *Sink) Insert(ctx context.Context, rows []Row) error {
	if len(rows) == 0 {
		return nil
	}
	batch, err := s.conn.PrepareBatch(ctx, insert)
	if err != nil {
		return err
	}
	defer batch.Close()
	for _, r := range rows {
		e := r.Event
		var late uint8
		if r.IsLate {
			late = 1
		}
		if err := batch.Append(
			r.EventID, e.GetDeviceId(), e.GetDeviceModel(), e.GetOsVersion(), e.GetAppVersion(), e.GetRegion(),
			time.UnixMilli(e.GetEventTimestampMs()).UTC(),
			float32(e.GetBatteryDrainPctHr()), e.GetCpuWakeupsMin(), e.GetColdLaunchMs(), e.GetUiHangCount(),
			uint8(e.GetThermalState()), late,
		); err != nil {
			return err
		}
	}
	return batch.Send()
}
