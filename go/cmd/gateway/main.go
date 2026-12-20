// Command gateway is PulseGrid's stateless ingestion gateway.
//
// POST /v1/ingest/batch accepts a gzip-compressed TelemetryBatch over HTTP/1.1
// or cleartext HTTP/2 (h2c). It authenticates the API key, applies a
// per-client token bucket, validates every event, sends invalid ones to
// telemetry.dlq and valid ones to telemetry.raw (keyed by device_id).
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
	"github.com/redis/go-redis/v9"
	"github.com/twmb/franz-go/pkg/kgo"

	"pulsegrid/internal/config"
	"pulsegrid/internal/kafkax"
	"pulsegrid/internal/metrics"
	"pulsegrid/internal/ratelimit"
	"pulsegrid/internal/validate"
)

var (
	requestDuration = promauto.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "pulsegrid_gateway_request_duration_seconds",
		Help:    "Ingest request latency by HTTP status code.",
		Buckets: []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5},
	}, []string{"code"})
	eventsTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "pulsegrid_gateway_events_total",
		Help: "Events received, by result.",
	}, []string{"result"})
	dlqTotal = promauto.NewCounterVec(prometheus.CounterOpts{
		Name: "pulsegrid_gateway_dlq_total",
		Help: "Records sent to telemetry.dlq, by failing field.",
	}, []string{"field"})
	rateLimited = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsegrid_gateway_rate_limited_total",
		Help: "Requests rejected with 429.",
	})
	rateLimitErrors = promauto.NewCounter(prometheus.CounterOpts{
		Name: "pulsegrid_gateway_rate_limit_errors_total",
		Help: "Rate limiter failures (requests were allowed: fail-open).",
	})
)

func main() {
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("gateway exited", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	var (
		addr        = config.String("GATEWAY_ADDR", ":8090")
		metricsAddr = config.String("METRICS_ADDR", ":9100")
		brokers     = config.List("KAFKA_BROKERS", []string{"localhost:19092"})
		registry    = config.String("SCHEMA_REGISTRY_URL", "http://localhost:18081")
		redisAddr   = config.String("REDIS_ADDR", "localhost:16379")
		apiKeys     = config.List("API_KEYS", []string{"dev-key"})
		rate        = config.Float("RATE_LIMIT_EVENTS_PER_SEC", 5)
		burst       = config.Float("RATE_LIMIT_BURST", 600)
	)

	regCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	schemaID, err := kafkax.RegisterTelemetrySchema(regCtx, registry)
	cancel()
	if err != nil {
		return err
	}
	log.Info("telemetry schema registered", "schema_id", schemaID)

	kcl, err := kgo.NewClient(kafkax.ProducerOpts(brokers)...)
	if err != nil {
		return err
	}
	defer kcl.Close()

	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	defer rdb.Close()

	h := &handler{
		log:      log,
		producer: kcl,
		limiter:  ratelimit.New(rdb, rate, burst),
		schemaID: schemaID,
		bounds:   validate.DefaultBounds,
		now:      time.Now,
	}
	for _, k := range apiKeys {
		h.apiKeys = append(h.apiKeys, []byte(k))
	}

	mux := http.NewServeMux()
	mux.Handle("POST /v1/ingest/batch", h)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})

	var protocols http.Protocols
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true) // h2c for device clients
	srv := &http.Server{
		Addr:              addr,
		Handler:           mux,
		Protocols:         &protocols,
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       15 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       2 * time.Minute,
	}

	metrics.Serve(metricsAddr, log)
	errc := make(chan error, 1)
	go func() { errc <- srv.ListenAndServe() }()
	log.Info("gateway listening", "addr", addr)

	select {
	case err := <-errc:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
	case <-ctx.Done():
	}
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	return srv.Shutdown(shutdownCtx)
}
