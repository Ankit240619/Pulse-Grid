package main

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"math"
	"net/http"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"

	"pulsegrid/internal/kafkax"
	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/ratelimit"
	"pulsegrid/internal/validate"
)

const (
	maxCompressedBytes   = 1 << 20 // 1 MiB on the wire
	maxDecompressedBytes = 8 << 20 // 8 MiB after gunzip (gzip-bomb guard)
	maxEventsPerBatch    = 1000
	maxDLQPayloadBytes   = 64 << 10
)

// producer is the subset of *kgo.Client the handler needs (fakeable in tests).
type producer interface {
	ProduceSync(ctx context.Context, rs ...*kgo.Record) kgo.ProduceResults
}

// limiter is the subset of *ratelimit.Limiter the handler needs.
type limiter interface {
	Allow(ctx context.Context, clientID string, cost int) (ratelimit.Result, error)
}

type handler struct {
	log      *slog.Logger
	producer producer
	limiter  limiter
	schemaID int
	apiKeys  [][]byte
	bounds   validate.Bounds
	now      func() time.Time
}

type rejection struct {
	Index  int    `json:"index"`
	Field  string `json:"field"`
	Reason string `json:"reason"`
}

type ingestResponse struct {
	Accepted int         `json:"accepted"`
	Rejected int         `json:"rejected"`
	Errors   []rejection `json:"errors,omitempty"`
}

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	start := h.now()
	code := h.serve(w, r)
	requestDuration.WithLabelValues(strconv.Itoa(code)).Observe(time.Since(start).Seconds())
}

func (h *handler) serve(w http.ResponseWriter, r *http.Request) int {
	ctx := r.Context()

	if !h.authorized(r.Header.Get("X-API-Key")) {
		return writeError(w, http.StatusUnauthorized, "invalid or missing X-API-Key")
	}
	clientID := r.Header.Get("X-Client-Id")
	if clientID == "" || len(clientID) > 128 {
		return writeError(w, http.StatusBadRequest, "missing or invalid X-Client-Id")
	}

	raw, status, err := readBody(w, r)
	if err != nil {
		if status == http.StatusBadRequest {
			h.deadLetterPayload(ctx, clientID, raw, "decompress_error", err)
		}
		return writeError(w, status, err.Error())
	}

	var batch pb.TelemetryBatch
	if err := proto.Unmarshal(raw, &batch); err != nil {
		h.deadLetterPayload(ctx, clientID, raw, "decode_error", err)
		return writeError(w, http.StatusBadRequest, "body is not a TelemetryBatch")
	}
	n := len(batch.GetEvents())
	if n == 0 {
		return writeError(w, http.StatusBadRequest, "empty batch")
	}
	if n > maxEventsPerBatch {
		return writeError(w, http.StatusRequestEntityTooLarge, "too many events in batch")
	}

	// Rate limit by event count. If Redis is unavailable we fail open (and
	// count it) rather than drop telemetry for the whole fleet.
	res, err := h.limiter.Allow(ctx, clientID, n)
	switch {
	case err != nil:
		rateLimitErrors.Inc()
		h.log.Warn("rate limiter unavailable, failing open", "err", err)
	case !res.Allowed:
		rateLimited.Inc()
		secs := int(math.Ceil(res.RetryAfter.Seconds()))
		w.Header().Set("Retry-After", strconv.Itoa(max(secs, 1)))
		return writeError(w, http.StatusTooManyRequests, "rate limit exceeded")
	}

	now := h.now()
	records := make([]*kgo.Record, 0, n)
	resp := ingestResponse{}
	for i, ev := range batch.GetEvents() {
		if verr := validate.Event(ev, now, h.bounds); verr != nil {
			resp.Rejected++
			if len(resp.Errors) < 10 {
				resp.Errors = append(resp.Errors, rejection{i, verr.Field, verr.Reason})
			}
			payload, _ := proto.Marshal(ev)
			records = append(records, dlqRecord(ev.GetDeviceId(), payload, clientID, verr.Field, verr.Reason, now))
			eventsTotal.WithLabelValues("rejected").Inc()
			dlqTotal.WithLabelValues(verr.Field).Inc()
			continue
		}
		value, err := kafkax.AppendEncodeEvent(make([]byte, 0, 96), h.schemaID, ev)
		if err != nil {
			return writeError(w, http.StatusInternalServerError, "encode failed")
		}
		records = append(records, &kgo.Record{
			Topic: kafkax.TopicRaw,
			Key:   []byte(ev.GetDeviceId()),
			Value: value,
		})
		resp.Accepted++
		eventsTotal.WithLabelValues("accepted").Inc()
	}

	// Respond only after Kafka (acks=all) has the records: a 202 is durable.
	if err := h.producer.ProduceSync(ctx, records...).FirstErr(); err != nil {
		h.log.Error("produce failed", "err", err, "client_id", clientID)
		return writeError(w, http.StatusServiceUnavailable, "event log unavailable, retry")
	}
	return writeJSON(w, http.StatusAccepted, resp)
}

func (h *handler) authorized(key string) bool {
	k := []byte(key)
	ok := false
	for _, valid := range h.apiKeys {
		// Constant-time comparison; check every key to avoid timing leaks.
		if subtle.ConstantTimeCompare(k, valid) == 1 {
			ok = true
		}
	}
	return ok
}

// readBody reads the (optionally gzip-compressed) body with hard limits on
// both compressed and decompressed size. On a decompression failure it returns
// the raw bytes it read so they can be dead-lettered.
func readBody(w http.ResponseWriter, r *http.Request) ([]byte, int, error) {
	body := http.MaxBytesReader(w, r.Body, maxCompressedBytes)
	compressed, err := io.ReadAll(body)
	if err != nil {
		var mbe *http.MaxBytesError
		if errors.As(err, &mbe) {
			return nil, http.StatusRequestEntityTooLarge, errors.New("body too large")
		}
		return nil, http.StatusBadRequest, errors.New("failed to read body")
	}

	switch r.Header.Get("Content-Encoding") {
	case "", "identity":
		return compressed, 0, nil
	case "gzip":
		zr, err := gzip.NewReader(bytes.NewReader(compressed))
		if err != nil {
			return compressed, http.StatusBadRequest, errors.New("invalid gzip body")
		}
		out, err := io.ReadAll(io.LimitReader(zr, maxDecompressedBytes+1))
		if err != nil {
			return compressed, http.StatusBadRequest, errors.New("invalid gzip body")
		}
		if len(out) > maxDecompressedBytes {
			return nil, http.StatusRequestEntityTooLarge, errors.New("decompressed body too large")
		}
		return out, 0, nil
	default:
		return nil, http.StatusUnsupportedMediaType, errors.New("unsupported Content-Encoding")
	}
}

// deadLetterPayload sends an undecodable request body to the DLQ.
func (h *handler) deadLetterPayload(ctx context.Context, clientID string, raw []byte, reason string, cause error) {
	if len(raw) > maxDLQPayloadBytes {
		raw = raw[:maxDLQPayloadBytes]
	}
	rec := dlqRecord(clientID, raw, clientID, "body", reason+": "+cause.Error(), h.now())
	if err := h.producer.ProduceSync(ctx, rec).FirstErr(); err != nil {
		h.log.Error("dlq produce failed", "err", err)
	}
	dlqTotal.WithLabelValues("body").Inc()
}

func dlqRecord(key string, payload []byte, clientID, field, reason string, now time.Time) *kgo.Record {
	return &kgo.Record{
		Topic: kafkax.TopicDLQ,
		Key:   []byte(key),
		Value: payload,
		Headers: []kgo.RecordHeader{
			{Key: "client_id", Value: []byte(clientID)},
			{Key: "field", Value: []byte(field)},
			{Key: "reason", Value: []byte(reason)},
			{Key: "received_at", Value: []byte(now.UTC().Format(time.RFC3339Nano))},
		},
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) int {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
	return code
}

func writeError(w http.ResponseWriter, code int, msg string) int {
	return writeJSON(w, code, map[string]string{"error": msg})
}
