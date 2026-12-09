// Package main is a "dependency anchor" for the marketplace: one small function
// per library, each really using its package so `go mod tidy` keeps it and
// `go mod vendor` copies it. No function opens a network connection unless you
// call it. Move each section into its own package (internal/db, internal/vespa,
// internal/events, ...) once real code starts.
package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/caarlos0/env/v11"
	"github.com/google/go-cmp/cmp"
	"github.com/hamba/avro/v2"
	"github.com/jackc/pgerrcode"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/lmittmann/tint"
	"github.com/pressly/goose/v3"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/sr"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"golang.org/x/crypto/argon2"
	"golang.org/x/sync/errgroup"
	"golang.org/x/term"
	"golang.org/x/time/rate"
)

// ---- Config: caarlos0/env --------------------------------------------------

type Config struct {
	Env               string   `env:"APP_ENV" envDefault:"development"`
	DatabaseURL       string   `env:"DATABASE_URL" envDefault:"postgres://app:app@localhost:5432/app"`
	KafkaBrokers      []string `env:"KAFKA_BROKERS" envSeparator:"," envDefault:"localhost:9092"`
	SchemaRegistryURL string   `env:"SCHEMA_REGISTRY_URL" envDefault:"http://localhost:8081"`
	VespaURL          string   `env:"VESPA_URL" envDefault:"http://localhost:8080"`
}

func loadConfig() (Config, error) {
	return env.ParseAs[Config]()
}

// ---- Logging: slog + tint (colored in a terminal) + x/term -----------------

// newLogger gives colored output in development (only when stderr is a real
// terminal) and JSON in production, which is what Loki / Grafana expect.
func newLogger(dev bool) *slog.Logger {
	if dev {
		isTTY := term.IsTerminal(int(os.Stderr.Fd()))
		return slog.New(tint.NewHandler(os.Stderr, &tint.Options{
			Level:      slog.LevelDebug,
			TimeFormat: time.Kitchen,
			NoColor:    !isTTY,
		}))
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
}

// ---- Database: pgx, pgerrcode, goose ---------------------------------------

// newPostgres builds a pgx pool. It connects lazily (no network until first use).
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

// isUniqueViolation reports whether err is a Postgres unique-constraint error
// (for example a duplicate email or duplicate idempotency key).
func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == pgerrcode.UniqueViolation
}

// migrateUp applies goose SQL migrations from dir using the pgx pool.
func migrateUp(ctx context.Context, pool *pgxpool.Pool, dir string) error {
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()

	p, err := goose.NewProvider(goose.DialectPostgres, db, os.DirFS(dir))
	if err != nil {
		return fmt.Errorf("goose provider: %w", err)
	}
	if _, err := p.Up(ctx); err != nil {
		return fmt.Errorf("migrate up: %w", err)
	}
	return nil
}

// ---- Auth: x/crypto (argon2id password hashing) ----------------------------

// hashPassword returns "argon2id$<salt>$<key>". Store this, never the password.
// For production, also store the cost parameters so you can raise them later.
func hashPassword(pw string) (string, error) {
	salt := make([]byte, 16)
	if _, err := rand.Read(salt); err != nil {
		return "", fmt.Errorf("salt: %w", err)
	}
	key := argon2.IDKey([]byte(pw), salt, 1, 64*1024, 4, 32)
	return fmt.Sprintf("argon2id$%s$%s",
		base64.RawStdEncoding.EncodeToString(salt),
		base64.RawStdEncoding.EncodeToString(key)), nil
}

// ---- Events: Kafka (franz-go) + Schema Registry (franz-go/pkg/sr) + Avro ---

// newKafka builds a franz-go client for one topic and consumer group.
func newKafka(brokers []string, group, topic string) (*kgo.Client, error) {
	return kgo.NewClient(
		kgo.SeedBrokers(brokers...),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.DefaultProduceTopic(topic),
	)
}

// ListingEvent is the message published whenever a listing changes.
type ListingEvent struct {
	ID         string `avro:"id"`
	Title      string `avro:"title"`
	PriceCents int64  `avro:"price_cents"`
	Status     string `avro:"status"`
}

const listingEventSchema = `{
  "type": "record",
  "name": "ListingEvent",
  "namespace": "marketplace",
  "fields": [
    {"name": "id", "type": "string"},
    {"name": "title", "type": "string"},
    {"name": "price_cents", "type": "long"},
    {"name": "status", "type": "string"}
  ]
}`

// newListingSerde registers the Avro schema under subject (for example
// "listings-value") in the schema registry and returns a Serde that encodes
// and decodes with the registry's wire format (magic byte + schema ID).
func newListingSerde(ctx context.Context, registryURL, subject string) (*sr.Serde, error) {
	rcl, err := sr.NewClient(sr.URLs(registryURL))
	if err != nil {
		return nil, fmt.Errorf("schema registry client: %w", err)
	}
	ss, err := rcl.CreateSchema(ctx, subject, sr.Schema{
		Schema: listingEventSchema,
		Type:   sr.TypeAvro,
	})
	if err != nil {
		return nil, fmt.Errorf("register schema: %w", err)
	}
	schema, err := avro.Parse(listingEventSchema)
	if err != nil {
		return nil, fmt.Errorf("parse avro schema: %w", err)
	}

	serde := new(sr.Serde)
	serde.Register(ss.ID, ListingEvent{},
		sr.EncodeFn(func(v any) ([]byte, error) { return avro.Marshal(schema, v) }),
		sr.DecodeFn(func(b []byte, v any) error { return avro.Unmarshal(schema, b, v) }),
	)
	return serde, nil
}

// publishListing encodes ev with the registry wire format and produces it.
// Keying by listing ID keeps all changes to one listing in order.
func publishListing(ctx context.Context, kc *kgo.Client, serde *sr.Serde, ev ListingEvent) error {
	val, err := serde.Encode(ev)
	if err != nil {
		return fmt.Errorf("encode: %w", err)
	}
	return kc.ProduceSync(ctx, &kgo.Record{Key: []byte(ev.ID), Value: val}).FirstErr()
}

// ---- Search: Vespa over HTTP (no Go SDK exists; net/http is the client) ----

type VespaClient struct {
	base string
	http *http.Client
}

// newVespa returns a client with one shared, tuned connection pool.
func newVespa(baseURL string) *VespaClient {
	return &VespaClient{
		base: strings.TrimRight(baseURL, "/"),
		http: &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        512,
				MaxIdleConnsPerHost: 512,
				IdleConnTimeout:     90 * time.Second,
				ForceAttemptHTTP2:   true, // takes effect over TLS
			},
		},
	}
}

type VespaHit struct {
	ID        string         `json:"id"`
	Relevance float64        `json:"relevance"`
	Fields    map[string]any `json:"fields"`
}

type vespaSearchResponse struct {
	Root struct {
		Fields struct {
			TotalCount int `json:"totalCount"`
		} `json:"fields"`
		Children []VespaHit `json:"children"`
	} `json:"root"`
}

// Search runs POST /search/ with a JSON body such as:
//
//	{"yql": "select * from listing where userQuery()", "query": "red jacket",
//	 "hits": 20, "ranking": "default", "timeout": "300ms"}
func (v *VespaClient) Search(ctx context.Context, body map[string]any) ([]VespaHit, int, error) {
	buf, err := json.Marshal(body)
	if err != nil {
		return nil, 0, fmt.Errorf("marshal query: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, v.base+"/search/", bytes.NewReader(buf))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := v.http.Do(req)
	if err != nil {
		return nil, 0, fmt.Errorf("vespa search: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		return nil, 0, fmt.Errorf("vespa search: status %d: %s", resp.StatusCode, msg)
	}

	var out vespaSearchResponse
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return nil, 0, fmt.Errorf("decode response: %w", err)
	}
	return out.Root.Children, out.Root.Fields.TotalCount, nil
}

// Put writes (creates or replaces) one document via POST /document/v1/.
// It retries 429 and 5xx responses with exponential backoff.
func (v *VespaClient) Put(ctx context.Context, namespace, docType, id string, fields map[string]any) error {
	endpoint := fmt.Sprintf("%s/document/v1/%s/%s/docid/%s", v.base, namespace, docType, url.PathEscape(id))
	payload, err := json.Marshal(map[string]any{"fields": fields})
	if err != nil {
		return fmt.Errorf("marshal document: %w", err)
	}

	const attempts = 4
	var lastErr error
	for i := 0; i < attempts; i++ {
		if i > 0 {
			select {
			case <-time.After(100 * time.Millisecond << i):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
		if err != nil {
			return err
		}
		req.Header.Set("Content-Type", "application/json")

		resp, err := v.http.Do(req)
		if err != nil {
			lastErr = err
			continue
		}
		msg, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<10))
		resp.Body.Close()

		switch {
		case resp.StatusCode == http.StatusOK:
			return nil
		case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500:
			lastErr = fmt.Errorf("vespa put %s: status %d: %s", id, resp.StatusCode, msg)
		default:
			return fmt.Errorf("vespa put %s: status %d: %s", id, resp.StatusCode, msg)
		}
	}
	return lastErr
}

type VespaDoc struct {
	ID     string
	Fields map[string]any
}

// Feed writes documents from a channel with a worker pool (errgroup) and a
// rate limit (x/time/rate). The producer must close docs and should stop when
// ctx is cancelled. For very large batch loads prefer `vespa feed` or the Java
// vespa-feed-client; use this for steady, application-level writes.
func (v *VespaClient) Feed(ctx context.Context, namespace, docType string, docs <-chan VespaDoc, workers int, perSecond float64) error {
	g, ctx := errgroup.WithContext(ctx)
	limiter := rate.NewLimiter(rate.Limit(perSecond), workers)

	for i := 0; i < workers; i++ {
		g.Go(func() error {
			for d := range docs {
				if err := limiter.Wait(ctx); err != nil {
					return err
				}
				if err := v.Put(ctx, namespace, docType, d.ID, d.Fields); err != nil {
					return err
				}
			}
			return nil
		})
	}
	return g.Wait()
}

// ---- Testing helper: go-cmp ------------------------------------------------

// diff returns a readable diff of two values, "" when equal.
func diff(want, got any) string {
	return cmp.Diff(want, got)
}

// ---- Metrics: Prometheus (scraped, then shown in Grafana) ------------------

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

// ---- Tracing: OpenTelemetry over OTLP/HTTP (Tempo / Grafana Alloy) ---------

// initTracing reads OTEL_EXPORTER_OTLP_ENDPOINT from the environment.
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

// ---- main ------------------------------------------------------------------

func main() {
	ctx := context.Background()

	cfg, err := loadConfig()
	if err != nil {
		fmt.Fprintln(os.Stderr, "config:", err)
		os.Exit(1)
	}
	log := newLogger(cfg.Env != "production")

	pool, err := newPostgres(ctx, cfg.DatabaseURL)
	if err != nil {
		log.Error("postgres", "err", err)
		os.Exit(1)
	}
	defer pool.Close()

	kc, err := newKafka(cfg.KafkaBrokers, "marketplace-indexer", "listings")
	if err != nil {
		log.Error("kafka", "err", err)
		os.Exit(1)
	}
	defer kc.Close()

	_ = newVespa(cfg.VespaURL)
	metricsHandler, _ := newMetrics()
	_ = diff(1, 1)

	shutdown, err := initTracing(ctx, "marketplace")
	if err != nil {
		log.Error("tracing", "err", err)
		os.Exit(1)
	}
	defer shutdown(ctx)

	http.Handle("/metrics", metricsHandler)
	log.Info("dependencies wired; not starting a server in this check")
}
