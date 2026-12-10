package main

// Test-only dependency anchor for testcontainers-go. It lives in a _test.go
// file so Docker/testcontainers code is never compiled into the app binary.
// `go mod vendor` still vendors it because it is imported by this module's tests.
//
// The test is skipped unless RUN_CONTAINER_TESTS=1 (it needs a running Docker).
//
// Other ready-made modules exist, for example .../modules/kafka, .../modules/redpanda
// and .../modules/redis; add them the same way when you need them.

import (
	"context"
	"os"
	"testing"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
)

func TestPostgresContainer(t *testing.T) {
	if os.Getenv("RUN_CONTAINER_TESTS") != "1" {
		t.Skip("set RUN_CONTAINER_TESTS=1 to run container tests (needs Docker)")
	}
	ctx := context.Background()

	ctr, err := postgres.Run(ctx, "postgres:17-alpine",
		postgres.WithDatabase("app"),
		postgres.WithUsername("app"),
		postgres.WithPassword("app"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start postgres: %v", err)
	}
	testcontainers.CleanupContainer(t, ctr)

	dsn, err := ctr.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("dsn: %v", err)
	}

	pool, err := newPostgres(ctx, dsn)
	if err != nil {
		t.Fatalf("pool: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}
	if d := diff(1, 1); d != "" {
		t.Fatalf("unexpected diff: %s", d)
	}
}
