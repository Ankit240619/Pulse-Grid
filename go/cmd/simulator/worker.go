package main

import (
	"bytes"
	"compress/gzip"
	"container/heap"
	"context"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/protobuf/proto"

	"pulsegrid/internal/faults"
	pb "pulsegrid/internal/pb/pulsegrid/v1"
	"pulsegrid/internal/sim"
)

// worker owns a shard of devices and sends their batches sequentially. A few
// dozen workers sharing one multiplexed HTTP/2 connection scale far better
// than one goroutine and timer per device.
type worker struct {
	id      int
	cfg     settings
	faults  *faults.Store
	sender  *sender
	rng     *rand.Rand
	devices []*sim.Device
	held    heldQueue // batches waiting for delayed delivery
	buf     bytes.Buffer
	zw      *gzip.Writer
}

func (w *worker) run(ctx context.Context) {
	w.zw = gzip.NewWriter(&w.buf)
	t := time.NewTicker(250 * time.Millisecond)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			w.tick(ctx, now)
		}
	}
}

func (w *worker) tick(ctx context.Context, now time.Time) {
	// Deliver held batches whose time has come (late data and retries).
	for w.held.Len() > 0 && !w.held[0].at.After(now) {
		h := heap.Pop(&w.held).(held)
		w.deliver(ctx, h.clientID, h.body, h.events, h.kind)
	}

	for _, d := range w.devices {
		if d.Next.After(now) {
			continue
		}
		d.Next = d.Next.Add(w.cfg.interval)
		if d.Next.Before(now) { // fell behind; skip ahead instead of bursting
			d.Next = now.Add(w.cfg.interval)
		}
		w.emit(ctx, d, now)
	}
}

// emit samples one batch for d and sends it, applying chaos.
func (w *worker) emit(ctx context.Context, d *sim.Device, now time.Time) {
	mult := w.faults.For(d.OSVersion, d.AppVersion, d.Model.Name, d.Region)
	n := w.cfg.samplesPerBatch
	step := w.cfg.interval / time.Duration(n)

	batch := &pb.TelemetryBatch{Events: make([]*pb.DeviceMetricEvent, 0, n)}
	for i := range n {
		ev := d.Sample(w.rng, now.Add(-time.Duration(n-1-i)*step), mult)
		if w.rng.Float64() < w.cfg.poisonRate {
			sim.Poison(w.rng, ev)
			eventsTotal.WithLabelValues("poison").Inc()
		}
		batch.Events = append(batch.Events, ev)
	}

	body := w.encode(batch)
	if w.rng.Float64() < w.cfg.corruptBodyRate {
		body = w.corrupt(body)
		eventsTotal.WithLabelValues("poison").Add(float64(n))
	}

	// Offline device: hold the whole batch for 15-60 minutes.
	if w.rng.Float64() < w.cfg.lateRate {
		delay := 15*time.Minute + time.Duration(w.rng.Int64N(int64(45*time.Minute)))
		heap.Push(&w.held, held{at: now.Add(delay), clientID: d.ID, body: body, events: n, kind: "late"})
		return
	}

	code := w.deliver(ctx, d.ID, body, n, "normal")
	// Simulated client timeout: the response was lost, so the device retries
	// the identical batch (same event_ids). Dedup must drop these.
	if code == http.StatusAccepted && w.rng.Float64() < w.cfg.dupRate {
		w.deliver(ctx, d.ID, body, n, "duplicate")
	}
}

// deliver sends one body and schedules a retry on transient failure.
func (w *worker) deliver(ctx context.Context, clientID string, body []byte, events int, kind string) int {
	code, retryAfter := w.sender.send(ctx, clientID, body)
	eventsTotal.WithLabelValues(kind).Add(float64(events))
	if code == http.StatusTooManyRequests || code == http.StatusServiceUnavailable || code == 0 {
		if retryAfter == 0 {
			retryAfter = 5 * time.Second
		}
		heap.Push(&w.held, held{at: time.Now().Add(retryAfter), clientID: clientID, body: body, events: events, kind: "retry"})
	}
	return code
}

func (w *worker) encode(batch *pb.TelemetryBatch) []byte {
	raw, _ := proto.Marshal(batch)
	w.buf.Reset()
	w.zw.Reset(&w.buf)
	_, _ = w.zw.Write(raw)
	_ = w.zw.Close()
	return bytes.Clone(w.buf.Bytes())
}

// corrupt returns either garbage bytes (bad gzip) or valid gzip wrapping
// bytes that are not a TelemetryBatch.
func (w *worker) corrupt(body []byte) []byte {
	if w.rng.IntN(2) == 0 {
		out := bytes.Clone(body)
		for i := 10; i < len(out); i += 7 {
			out[i] ^= 0xff
		}
		return out
	}
	garbage := make([]byte, 64)
	for i := range garbage {
		garbage[i] = byte(w.rng.Uint32())
	}
	garbage[0] = 0xff // invalid protobuf tag
	w.buf.Reset()
	w.zw.Reset(&w.buf)
	_, _ = w.zw.Write(garbage)
	_ = w.zw.Close()
	return bytes.Clone(w.buf.Bytes())
}

// sender is a shared HTTP/2 cleartext client.
type sender struct {
	url    string
	apiKey string
	client *http.Client
}

func newSender(url, apiKey string) *sender {
	var p http.Protocols
	p.SetUnencryptedHTTP2(true) // h2c with prior knowledge
	return &sender{
		url:    url,
		apiKey: apiKey,
		client: &http.Client{
			Timeout:   10 * time.Second,
			Transport: &http.Transport{Protocols: &p, MaxIdleConnsPerHost: 8},
		},
	}
}

// send posts body and returns the status code (0 on network error) and any
// Retry-After the server asked for.
func (s *sender) send(ctx context.Context, clientID string, body []byte) (int, time.Duration) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.url, bytes.NewReader(body))
	if err != nil {
		return 0, 0
	}
	req.Header.Set("Content-Type", "application/x-protobuf")
	req.Header.Set("Content-Encoding", "gzip")
	req.Header.Set("X-API-Key", s.apiKey)
	req.Header.Set("X-Client-Id", clientID)

	start := time.Now()
	resp, err := s.client.Do(req)
	requestDuration.Observe(time.Since(start).Seconds())
	if err != nil {
		requestsTotal.WithLabelValues("error").Inc()
		return 0, 0
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	requestsTotal.WithLabelValues(strconv.Itoa(resp.StatusCode)).Inc()

	var retry time.Duration
	if secs, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil {
		retry = time.Duration(secs) * time.Second
	}
	return resp.StatusCode, retry
}

// runAbuser hammers the gateway from one client id to exercise rate limiting.
func runAbuser(ctx context.Context, s settings, snd *sender) {
	rng := rand.New(rand.NewPCG(s.seed, 999_999))
	d := sim.NewDevice(999_999, rng)
	d.ID = "abuser-001"
	w := &worker{cfg: s, rng: rng, faults: faults.NewStore()}
	w.zw = gzip.NewWriter(&w.buf)

	t := time.NewTicker(time.Duration(float64(time.Second) / s.abuserRPS))
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			batch := &pb.TelemetryBatch{}
			for range s.samplesPerBatch {
				batch.Events = append(batch.Events, d.Sample(rng, now, faults.Identity))
			}
			snd.send(ctx, d.ID, w.encode(batch)) // 429s are expected; no retry
		}
	}
}

// held is a batch scheduled for delayed delivery.
type held struct {
	at       time.Time
	clientID string
	body     []byte
	events   int
	kind     string
}

// heldQueue is a min-heap of held batches ordered by delivery time.
type heldQueue []held

func (q heldQueue) Len() int           { return len(q) }
func (q heldQueue) Less(i, j int) bool { return q[i].at.Before(q[j].at) }
func (q heldQueue) Swap(i, j int)      { q[i], q[j] = q[j], q[i] }
func (q *heldQueue) Push(x any)        { *q = append(*q, x.(held)) }
func (q *heldQueue) Pop() any {
	old := *q
	n := len(old)
	x := old[n-1]
	*q = old[:n-1]
	return x
}
