//go:build integration

package stats

import (
	"bytes"
	"context"
	"log/slog"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
)

func TestCollect_outbox와_후보_차량_지표를_모은다(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatal(err)
		}
	}

	now := time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)
	c := NewCollector(pool, time.Minute, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), prometheus.NewRegistry())
	c.now = func() time.Time { return now }

	// 빈 DB
	if err := c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	if s, ok := c.Latest(); !ok || s != (Snapshot{CollectedAt: now}) {
		t.Fatalf("empty = %+v %v", s, ok)
	}

	for i, row := range []struct {
		status string
		age    time.Duration
	}{{"PENDING", 5 * time.Minute}, {"PENDING", time.Minute}, {"FAILED", time.Hour}, {"PUBLISHED", 2 * time.Hour}} {
		exec(`INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload, status, created_at, updated_at)
			VALUES ('T', $1, 'E', '{}', $2, $3, $3)`, i, row.status, now.Add(-row.age))
	}
	// 후보: 주행 기록이 있고 연결되지 않은 차량. VIN-A는 trip 2개, VIN-B 1개, VIN-C는 연결됨.
	for i, vin := range []string{"VIN-A", "VIN-A", "VIN-B", "VIN-C"} {
		exec(`INSERT INTO trip (vehicle_id, tid, status, created_at, updated_at) VALUES ($1, $2, 'COMPLETED', $3, $3)`, vin, i, now)
	}
	exec(`INSERT INTO app_user (sub, created_at, updated_at) VALUES ('11111111-2222-3333-4444-555555555555', $1, $1)`, now)
	exec(`INSERT INTO vehicle_public_id (vehicle_id, public_id, key_version, created_at) VALUES ('VIN-C', 'p', 1, $1)`, now)
	exec(`INSERT INTO vehicle_link (sub, vehicle_id, linked_at, created_at, updated_at)
		VALUES ('11111111-2222-3333-4444-555555555555', 'VIN-C', $1, $1, $1)`, now)

	if err := c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	s, _ := c.Latest()
	want := Snapshot{PendingRows: 2, OldestPendingAge: 5 * time.Minute, FailedRows: 1, LinkCandidates: 2, CollectedAt: now}
	if s != want {
		t.Errorf("snapshot = %+v, want %+v", s, want)
	}
	if v := testutil.ToFloat64(c.oldest); v != 300 {
		t.Errorf("oldest gauge = %v", v)
	}
	if v := testutil.ToFloat64(c.candidates); v != 2 {
		t.Errorf("candidates gauge = %v", v)
	}
}

func TestCollect_DB_오류면_마지막_값을_유지하고_오류를_센다(t *testing.T) {
	ctx := context.Background()
	pool, err := postgres.NewPool(ctx, pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	c := NewCollector(pool, time.Minute, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), prometheus.NewRegistry())
	if err := c.Collect(ctx); err != nil {
		t.Fatal(err)
	}
	before, _ := c.Latest()
	pool.Close()

	if err := c.Collect(ctx); err == nil {
		t.Fatal("expected error after pool close")
	}
	after, ok := c.Latest()
	if !ok || after != before {
		t.Errorf("latest changed on error: %+v -> %+v", before, after)
	}
	if testutil.ToFloat64(c.errors) != 1 {
		t.Error("errors counter not incremented")
	}
}
