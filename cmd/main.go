// Package main is a "dependency anchor": one tiny function per library you plan
// to use. Each function really uses its package (so `go mod tidy` keeps it and
// `go mod vendor` copies it), but none of them open a network connection.
//
// Replace the bodies with real code as the project grows.
package main

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	"github.com/google/go-cmp/cmp"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/meilisearch/meilisearch-go"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.45.0"
)

// ---- Database: pgx ---------------------------------------------------------

// newPostgres builds a pgx connection pool. pgxpool connects lazily, so this
// does not touch the network until the first query.
func newPostgres(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, fmt.Errorf("parse dsn: %w", err)
	}
	cfg.MaxConns = 20
	cfg.MinConns = 2
	cfg.MaxConnLifetime = time.Hour
	return pgxpool.NewWithConfig(ctx, cfg)
}

// ---- Search: Meilisearch ---------------------------------------------------

// newMeili returns a Meilisearch client (official Go SDK, MIT licensed).
func newMeili(url, apiKey string) meilisearch.ServiceManager {
	return meilisearch.New(url, meilisearch.WithAPIKey(apiKey))
}

// ---- Testing: go-cmp (and stdlib cmp lives in the standard library) --------

// diff returns a human-readable diff of two values, "" when equal.
// Use it in tests: if d := diff(want, got); d != "" { t.Error(d) }
func diff(want, got any) string {
	return cmp.Diff(want, got)
}

// ---- Metrics: Prometheus (scraped by Grafana / Prometheus) -----------------

// newMetrics creates a registry with Go runtime + process collectors and one
// example counter, and returns the handler to mount at /metrics.
func newMetrics() (http.Handler, *prometheus.CounterVec) {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	requests := prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "app_http_requests_total",
		Help: "HTTP requests by route and status.",
	}, []string{"route", "status"})
	reg.MustRegister(requests)
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{}), requests
}

// ---- Tracing: OpenTelemetry (OTLP -> Tempo / Grafana Alloy / collector) -----

// initTracing wires an OTLP/HTTP trace exporter. The endpoint comes from the
// standard OTEL_EXPORTER_OTLP_ENDPOINT env var. Call the returned func on exit.
func initTracing(ctx context.Context, service string) (func(context.Context) error, error) {
	exp, err := otlptracehttp.New(ctx)
	if err != nil {
		return nil, fmt.Errorf("otlp exporter: %w", err)
	}
	res, err := resource.Merge(resource.Default(),
		resource.NewWithAttributes(semconv.SchemaURL, semconv.ServiceName(service)))
	if err != nil {
		return nil, fmt.Errorf("resource: %w", err)
	}
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exp),
		sdktrace.WithResource(res),
	)
	otel.SetTracerProvider(tp)
	return tp.Shutdown, nil
}

// ---- Logging: stdlib slog (JSON, ready for Loki) ---------------------------

func newLogger() *slog.Logger {
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

// ---- main ------------------------------------------------------------------

func main() {
	ctx := context.Background()
	log := newLogger()

	// Build everything once so the compiler (and go mod vendor) sees each package.
	pool, err := newPostgres(ctx, "postgres://user:pass@localhost:5432/app")
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	_ = newMeili("http://localhost:7700", "masterKey")
	metricsHandler, _ := newMetrics()
	_ = diff(1, 1)

	shutdown, err := initTracing(ctx, "deps-check")
	if err != nil {
		log.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer shutdown(ctx)

	http.Handle("/metrics", metricsHandler)
	log.Info("dependencies wired; not starting a server in this check")
}
