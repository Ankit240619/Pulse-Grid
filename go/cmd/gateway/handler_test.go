package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"pulsegrid/internal/kafkax"
	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/ratelimit"
	"pulsegrid/internal/validate"
)

type fakeProducer struct{ records []*kgo.Record }

func (f *fakeProducer) ProduceSync(_ context.Context, rs ...*kgo.Record) kgo.ProduceResults {
	f.records = append(f.records, rs...)
	out := make(kgo.ProduceResults, len(rs))
	for i, r := range rs {
		out[i] = kgo.ProduceResult{Record: r}
	}
	return out
}

func (f *fakeProducer) topic(t string) []*kgo.Record {
	var out []*kgo.Record
	for _, r := range f.records {
		if r.Topic == t {
			out = append(out, r)
		}
	}
	return out
}

type fakeLimiter struct{ allow bool }

func (f fakeLimiter) Allow(context.Context, string, int) (ratelimit.Result, error) {
	return ratelimit.Result{Allowed: f.allow, RetryAfter: 1500 * time.Millisecond}, nil
}

var testNow = time.Date(2026, 12, 20, 12, 0, 0, 0, time.UTC)

func newTestHandler(allow bool) (*handler, *fakeProducer) {
	fp := &fakeProducer{}
	return &handler{
		log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		producer: fp,
		limiter:  fakeLimiter{allow: allow},
		schemaID: 1,
		apiKeys:  [][]byte{[]byte("k")},
		bounds:   validate.DefaultBounds,
		now:      func() time.Time { return testNow },
	}, fp
}

func event(id string) *pb.DeviceMetricEvent {
	return &pb.DeviceMetricEvent{
		EventId: id, DeviceId: "dev-1", DeviceModel: "Phone16", OsVersion: "18.1.0",
		AppVersion: "4.12.1", Region: "us-east", EventTimestampMs: testNow.UnixMilli(),
		BatteryDrainPctHr: 4, CpuWakeupsMin: 30, ColdLaunchMs: 400,
	}
}

func gz(b []byte) []byte {
	var buf bytes.Buffer
	zw := gzip.NewWriter(&buf)
	_, _ = zw.Write(b)
	_ = zw.Close()
	return buf.Bytes()
}

func post(h http.Handler, body []byte, hdr map[string]string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, "/v1/ingest/batch", bytes.NewReader(body))
	req.Header.Set("X-API-Key", "k")
	req.Header.Set("X-Client-Id", "dev-1")
	req.Header.Set("Content-Encoding", "gzip")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func TestMixedBatch(t *testing.T) {
	h, fp := newTestHandler(true)
	bad := event("not-a-uuid")
	batch := &pb.TelemetryBatch{Events: []*pb.DeviceMetricEvent{
		event("7f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d11"),
		bad,
		event("8f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d12"),
	}}
	raw, _ := proto.Marshal(batch)
	rec := post(h, gz(raw), nil)

	if rec.Code != http.StatusAccepted {
		t.Fatalf("status %d: %s", rec.Code, rec.Body)
	}
	var resp ingestResponse
	_ = json.Unmarshal(rec.Body.Bytes(), &resp)
	if resp.Accepted != 2 || resp.Rejected != 1 || resp.Errors[0].Index != 1 {
		t.Fatalf("unexpected response %+v", resp)
	}
	rawRecs := fp.topic(kafkax.TopicRaw)
	if len(rawRecs) != 2 || len(fp.topic(kafkax.TopicDLQ)) != 1 {
		t.Fatalf("raw=%d dlq=%d", len(rawRecs), len(fp.topic(kafkax.TopicDLQ)))
	}
	if string(rawRecs[0].Key) != "dev-1" {
		t.Fatalf("raw records must be keyed by device_id, got %q", rawRecs[0].Key)
	}
	var got pb.DeviceMetricEvent
	if _, err := kafkax.DecodeEvent(rawRecs[0].Value, &got); err != nil || got.GetEventId() != batch.Events[0].EventId {
		t.Fatalf("raw value not decodable: %v", err)
	}
}

func TestRejections(t *testing.T) {
	okBatch, _ := proto.Marshal(&pb.TelemetryBatch{Events: []*pb.DeviceMetricEvent{event("7f0c2f7e-2b7a-4d6e-9a51-0c6b8b3f2d11")}})
	bomb := gz(make([]byte, maxDecompressedBytes+10)) // compresses to a few KB

	tests := []struct {
		name    string
		allow   bool
		body    []byte
		hdr     map[string]string
		code    int
		wantDLQ bool
	}{
		{"bad api key", true, gz(okBatch), map[string]string{"X-API-Key": "nope"}, http.StatusUnauthorized, false},
		{"missing client id", true, gz(okBatch), map[string]string{"X-Client-Id": ""}, http.StatusBadRequest, false},
		{"corrupt gzip", true, []byte("definitely not gzip"), nil, http.StatusBadRequest, true},
		{"not a batch", true, gz([]byte{0xff, 0xff, 0xff}), nil, http.StatusBadRequest, true},
		{"gzip bomb", true, bomb, nil, http.StatusRequestEntityTooLarge, false},
		{"empty batch", true, gz(nil), nil, http.StatusBadRequest, false},
		{"rate limited", false, gz(okBatch), nil, http.StatusTooManyRequests, false},
		{"bad encoding", true, okBatch, map[string]string{"Content-Encoding": "br"}, http.StatusUnsupportedMediaType, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			h, fp := newTestHandler(tt.allow)
			rec := post(h, tt.body, tt.hdr)
			if rec.Code != tt.code {
				t.Fatalf("status %d, want %d: %s", rec.Code, tt.code, rec.Body)
			}
			if got := len(fp.topic(kafkax.TopicDLQ)) > 0; got != tt.wantDLQ {
				t.Fatalf("dlq=%v want %v", got, tt.wantDLQ)
			}
			if len(fp.topic(kafkax.TopicRaw)) != 0 {
				t.Fatal("rejected request must not produce to telemetry.raw")
			}
			if tt.code == http.StatusTooManyRequests && rec.Header().Get("Retry-After") != "2" {
				t.Fatalf("Retry-After = %q, want 2", rec.Header().Get("Retry-After"))
			}
		})
	}
}
