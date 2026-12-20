package kafkax

import (
	"testing"

	"google.golang.org/protobuf/proto"

	pb "pulsegrid/internal/pb/pulsegrid/v1"
)

func TestEncodeDecodeRoundTrip(t *testing.T) {
	in := &pb.DeviceMetricEvent{EventId: "e1", DeviceId: "d1", CpuWakeupsMin: 31, BatteryDrainPctHr: 4.5}
	b, err := AppendEncodeEvent(nil, 7, in)
	if err != nil {
		t.Fatal(err)
	}
	if b[0] != 0 || b[4] != 7 {
		t.Fatalf("bad header % x", b[:6])
	}
	var out pb.DeviceMetricEvent
	id, err := DecodeEvent(b, &out)
	if err != nil {
		t.Fatal(err)
	}
	if id != 7 || !proto.Equal(in, &out) {
		t.Fatalf("round trip mismatch: id=%d out=%v", id, &out)
	}
}

func TestDecodeRejectsGarbage(t *testing.T) {
	var out pb.DeviceMetricEvent
	for _, b := range [][]byte{nil, {1, 2, 3}, {9, 0, 0, 0, 1, 0, 1}} {
		if _, err := DecodeEvent(b, &out); err == nil {
			t.Fatalf("expected error for % x", b)
		}
	}
}
