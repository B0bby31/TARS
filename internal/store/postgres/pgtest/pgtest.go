// Package pgtest gives tests a PostgreSQL store of their own.
package pgtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/b0bby31/tars/internal/store/postgres"
)

// EnvURL names the database tests may use. Each test works in a schema of
// its own and drops it afterwards, so any database will do.
const EnvURL = "TEST_DATABASE_URL"

// URL returns the test database, skipping the test when there is none.
func URL(t testing.TB) string {
	t.Helper()
	url := os.Getenv(EnvURL)
	if url == "" {
		t.Skip(EnvURL + " is not set; skipping PostgreSQL test")
	}
	return url
}

// Schema creates an empty schema that is dropped when the test ends.
func Schema(t testing.TB) (url, schema string) {
	t.Helper()
	url = URL(t)
	var b [6]byte
	_, _ = rand.Read(b[:])
	schema = "tars_test_" + hex.EncodeToString(b[:])
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, url)
		if err != nil {
			t.Logf("drop schema %s: %v", schema, err)
			return
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP SCHEMA IF EXISTS "+pgx.Identifier{schema}.Sanitize()+" CASCADE"); err != nil {
			t.Logf("drop schema %s: %v", schema, err)
		}
	})
	return url, schema
}

// Open returns a store in a schema of its own. The caller closes it.
func Open(t testing.TB) *postgres.Store {
	t.Helper()
	url, schema := Schema(t)
	return OpenSchema(t, url, schema)
}

// OpenSchema opens another store on a schema, as a second replica would.
func OpenSchema(t testing.TB, url, schema string) *postgres.Store {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	st, err := postgres.Open(ctx, url, postgres.Options{Schema: schema})
	if err != nil {
		t.Fatalf("open store: %v", err)
	}
	return st
}
