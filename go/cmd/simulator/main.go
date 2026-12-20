// Command simulator emulates a fleet of edge devices sending gzip-compressed
// Protobuf telemetry batches to the ingestion gateway over HTTP/2 (h2c).
//
// Chaos injected on purpose:
//   - LATE_RATE (5%) of batches are held back 15-60 min (offline devices).
//   - DUP_RATE (2%) of delivered batches are re-sent with the same event_ids.
//   - POISON_RATE (0.5%) of events are corrupted; a few bodies are garbage.
//   - An optional abusive client hammers the gateway to trigger 429s.
//
// A control API on CONTROL_ADDR manages fault-injection rules (see pulsectl).
package main

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"sync"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"

	"pulsegrid/internal/config"
	"pulsegrid/internal/faults"
	"pulsegrid/internal/metrics"
	"pulsegrid/internal/sim"
)

var (
	requestsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "pulsegrid_sim_requests_total",
		Help: "Batches sent, by HTTP status (or 'error').",
	}, []string{"code"})
	eventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "pulsegrid_sim_events_total",
		Help: "Events generated, by kind (normal, late, duplicate, poison, retry).",
	}, []string{"kind"})
	requestDuration = promauto.NewHistogram(prometheus.HistogramOpts{
		Name:    "pulsegrid_sim_request_duration_seconds",
		Help:    "Client-observed ingest latency.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	})
	activeFaults = promauto.NewGauge(prometheus.GaugeOpts{
		Name: "pulsegrid_sim_active_faults",
		Help: "Number of active fault-injection rules.",
	})
)

type settings struct {
	gatewayURL      string
	apiKey          string
	devices         int
	workers         int
	interval        time.Duration
	samplesPerBatch int
	lateRate        float64
	dupRate         float64
	poisonRate      float64
	corruptBodyRate float64
	abuserRPS       float64
	seed            uint64
}

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	s := settings{
		gatewayURL:      config.String("GATEWAY_URL", "http://localhost:8090") + "/v1/ingest/batch",
		apiKey:          config.String("API_KEY", "dev-key"),
		devices:         config.Int("DEVICES", 50_000),
		workers:         config.Int("WORKERS", 64),
		interval:        config.Duration("SEND_INTERVAL", time.Minute),
		samplesPerBatch: config.Int("SAMPLES_PER_BATCH", 6),
		lateRate:        config.Float("LATE_RATE", 0.05),
		dupRate:         config.Float("DUP_RATE", 0.02),
		poisonRate:      config.Float("POISON_RATE", 0.005),
		corruptBodyRate: config.Float("CORRUPT_BODY_RATE", 0.001),
		abuserRPS:       config.Float("ABUSER_RPS", 20),
		seed:            uint64(config.Int("SEED", 42)),
	}

	store := faults.NewStore()
	metrics.Serve(config.String("METRICS_ADDR", ":9100"), log)
	go serveControl(ctx, log, config.String("CONTROL_ADDR", ":8091"), store)

	snd := newSender(s.gatewayURL, s.apiKey)

	// Build a deterministic fleet and shard it across workers.
	fleetRand := rand.New(rand.NewPCG(s.seed, 0))
	start := time.Now()
	workers := make([]*worker, s.workers)
	for i := range workers {
		workers[i] = &worker{
			id:     i,
			cfg:    s,
			faults: store,
			sender: snd,
			rng:    rand.New(rand.NewPCG(s.seed, uint64(i)+1)),
		}
	}
	for i := range s.devices {
		d := sim.NewDevice(i, fleetRand)
		d.Next = start.Add(time.Duration(fleetRand.Int64N(int64(s.interval)))) // stagger
		w := workers[i%s.workers]
		w.devices = append(w.devices, d)
	}
	log.Info("fleet ready", "devices", s.devices, "workers", s.workers,
		"approx_events_per_sec", float64(s.devices*s.samplesPerBatch)/s.interval.Seconds())

	var wg sync.WaitGroup
	for _, w := range workers {
		wg.Go(func() { w.run(ctx) })
	}
	if s.abuserRPS > 0 {
		wg.Go(func() { runAbuser(ctx, s, snd) })
	}
	wg.Wait()
	log.Info("simulator stopped")
}

// serveControl exposes the fault-injection API.
func serveControl(ctx context.Context, log *slog.Logger, addr string, store *faults.Store) {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/faults", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, store.List())
	})
	mux.HandleFunc("POST /v1/faults", func(w http.ResponseWriter, r *http.Request) {
		var rule faults.Rule
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<16)).Decode(&rule); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		added, err := store.Add(rule)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		activeFaults.Set(float64(len(store.List())))
		log.Info("fault added", "rule", added)
		writeJSON(w, http.StatusCreated, added)
	})
	mux.HandleFunc("DELETE /v1/faults", func(w http.ResponseWriter, _ *http.Request) {
		store.Clear()
		activeFaults.Set(0)
		log.Info("faults cleared")
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("DELETE /v1/faults/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil || !store.Remove(id) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "no such fault"})
			return
		}
		activeFaults.Set(float64(len(store.List())))
		log.Info("fault removed", "id", id)
		w.WriteHeader(http.StatusNoContent)
	})

	srv := &http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		_ = srv.Close()
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Error("control server stopped", "err", err)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
