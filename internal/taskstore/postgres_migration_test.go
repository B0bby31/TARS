package taskstore

import (
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"reflect"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/pressly/goose/v3"
)

// TestPostgresProfileSpecMigration upgrades a Milestone 1 schema (migration
// 00001 only) holding a pre-existing task, then checks that 00002 keeps that
// row readable (NULL profile_spec) and that new snapshots round-trip.
//
// It resets the tasks table in TEST_DATABASE_URL; point it at a throwaway database.
func TestPostgresProfileSpecMigration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live PostgreSQL migration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	// 1. Fresh Milestone 1 schema.
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS tasks, goose_db_version`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}
	subFS, err := fs.Sub(migrationsFS, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, stdlib.OpenDBFromPool(pool), subFS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 1); err != nil {
		t.Fatalf("migrate to 00001: %v", err)
	}

	// 2. A task written by Milestone 1 (no profile_spec column yet).
	if _, err := pool.Exec(ctx, `
		INSERT INTO tasks (task_id, profile, status, prompt, timeout_seconds)
		VALUES ('legacy01', 'default', 'Running', 'old task', 900)
	`); err != nil {
		t.Fatalf("insert legacy row: %v", err)
	}
	pool.Close()

	// 3. Opening the store applies 00002.
	s, err := NewPostgresStore(ctx, dsn)
	if err != nil {
		t.Fatalf("NewPostgresStore (upgrade): %v", err)
	}
	defer s.Close()

	legacy, err := s.GetTask(ctx, "legacy01")
	if err != nil {
		t.Fatalf("read legacy row after upgrade: %v", err)
	}
	if legacy.ProfileSpec != nil || legacy.Status != StatusRunning {
		t.Fatalf("legacy row = %+v", legacy)
	}

	// 4. New tasks store their profile snapshot.
	spec := json.RawMessage(`{"brain": {"harness": "agy", "image": "img"}, "hands": {"provider": "agent-sandbox", "readOnly": true}}`)
	if err := s.CreateTask(ctx, &Task{
		TaskID: "snap0001", Profile: "security-reviewer", Status: StatusQueued,
		Prompt: "p", BranchPrefix: "feat", TimeoutSeconds: 600, ProfileSpec: spec,
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetTask(ctx, "snap0001")
	if err != nil {
		t.Fatal(err)
	}
	var want, have any
	_ = json.Unmarshal(spec, &want)
	if err := json.Unmarshal(got.ProfileSpec, &have); err != nil || !reflect.DeepEqual(want, have) {
		t.Fatalf("profile_spec round trip: %s (%v)", got.ProfileSpec, err)
	}

	active, err := s.ListActiveTasks(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(active) != 2 {
		t.Fatalf("ListActiveTasks returned %d tasks, want 2", len(active))
	}
}

// TestPostgresSkillPacksMigration upgrades a Milestone 2 schema (migration
// 00002) holding a pre-existing task, then checks that 00003 keeps that row
// readable (NULL skill_packs) and that new SkillPack snapshots round-trip.
func TestPostgresSkillPacksMigration(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping live PostgreSQL migration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `DROP TABLE IF EXISTS tasks, goose_db_version`); err != nil {
		t.Fatalf("reset schema: %v", err)
	}
	subFS, err := fs.Sub(migrationsFS, "migrations")
	if err != nil {
		t.Fatal(err)
	}
	provider, err := goose.NewProvider(goose.DialectPostgres, stdlib.OpenDBFromPool(pool), subFS)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.UpTo(ctx, 2); err != nil {
		t.Fatalf("migrate to 00002: %v", err)
	}

	if _, err := pool.Exec(ctx, `
		INSERT INTO tasks (task_id, profile, status, prompt, timeout_seconds, profile_spec)
		VALUES ('m2task01', 'default', 'Running', 'm2 task', 900, '{"brain":{"harness":"agy","image":"img"},"hands":{"provider":"agent-sandbox"}}'::jsonb)
	`); err != nil {
		t.Fatalf("insert m2 row: %v", err)
	}
	pool.Close()

	s, err := NewPostgresStore(ctx, dsn)
	if err != nil {
		t.Fatalf("NewPostgresStore (upgrade): %v", err)
	}
	defer s.Close()

	legacy, err := s.GetTask(ctx, "m2task01")
	if err != nil {
		t.Fatalf("read m2 row after upgrade: %v", err)
	}
	if legacy.SkillPacks != nil || legacy.ProfileSpec == nil {
		t.Fatalf("m2 row = %+v", legacy)
	}

	packs := json.RawMessage(`[{"name":"core-workflows","source":{"oci":{"reference":"ghcr.io/b0bby31/tars-skill-pack-core:sha-1a2b3c4"}}}]`)
	if err := s.CreateTask(ctx, &Task{
		TaskID: "m3task01", Profile: "security-reviewer", Status: StatusQueued,
		Prompt: "p", BranchPrefix: "feat", TimeoutSeconds: 600, SkillPacks: packs,
	}); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetTask(ctx, "m3task01")
	if err != nil {
		t.Fatal(err)
	}
	var want, have any
	_ = json.Unmarshal(packs, &want)
	if err := json.Unmarshal(got.SkillPacks, &have); err != nil || !reflect.DeepEqual(want, have) {
		t.Fatalf("skill_packs round trip: %s (%v)", got.SkillPacks, err)
	}
}
