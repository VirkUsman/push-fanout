// Package pgtest gives a test package its own schema in the shared database.
//
// go test runs different packages in parallel. Two of them use Postgres, and
// the first version had both pointing at the same table in the public schema:
// the conformance suite truncated it while the end to end test was halfway
// through a fanout, and the end to end test failed in a way that looked like
// a lost notification. It is the right failure to have found in a test rather
// than from a report that people were missing alerts.
//
// Each package therefore gets a schema named after itself, created on demand
// and put on the connection's search_path, so Migrate builds its tables there
// and TRUNCATE cannot reach anybody else's.
package pgtest

import (
	"context"
	"fmt"
	"os"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Pool connects to DATABASE_URL with search_path set to schema, creating the
// schema if it is not there. It skips the test when DATABASE_URL is unset.
func Pool(t *testing.T, schema string) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("DATABASE_URL")
	if dsn == "" {
		t.Skip("DATABASE_URL is not set")
	}

	// Created on a throwaway connection, because the pooled ones will have
	// search_path pointing at a schema that does not exist yet.
	bootstrap, err := pgxpool.New(context.Background(), dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	if _, err := bootstrap.Exec(context.Background(),
		fmt.Sprintf(`CREATE SCHEMA IF NOT EXISTS %q`, schema)); err != nil {
		bootstrap.Close()
		t.Fatalf("create schema %s: %v", schema, err)
	}
	bootstrap.Close()

	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatalf("parse dsn: %v", err)
	}
	cfg.ConnConfig.RuntimeParams["search_path"] = schema

	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatalf("connect to %s: %v", schema, err)
	}
	t.Cleanup(p.Close)
	return p
}
