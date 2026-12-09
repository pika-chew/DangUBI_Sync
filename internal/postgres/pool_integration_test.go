//go:build integration

package postgres_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
)

func TestNewPool_분리된_계정정보로_접속하고_세션은_UTC다(t *testing.T) {
	db := pgtest.NewDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := postgres.NewPool(ctx, db)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("Ping: %v", err)
	}
	var tz, app string
	if err := pool.QueryRow(ctx, "SELECT current_setting('TimeZone'), current_setting('application_name')").Scan(&tz, &app); err != nil {
		t.Fatalf("query settings: %v", err)
	}
	if tz != "UTC" {
		t.Errorf("TimeZone = %q, want UTC", tz)
	}
	if app != "dangubi-sync" {
		t.Errorf("application_name = %q, want dangubi-sync", app)
	}
}

func TestNewPool_스키마_사본에_Sync가_쓰는_테이블이_있다(t *testing.T) {
	db := pgtest.NewDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := postgres.NewPool(ctx, db)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	tables := []string{
		"outbox", "vehicle_score_report", "driving_event", "trip",
		"app_user", "vehicle_public_id", "vehicle_link", "user_event_inbox",
	}
	for _, table := range tables {
		var exists bool
		if err := pool.QueryRow(ctx, "SELECT to_regclass($1) IS NOT NULL", "public."+table).Scan(&exists); err != nil {
			t.Fatalf("check %s: %v", table, err)
		}
		if !exists {
			t.Errorf("table %s missing from pgtest/schema.sql", table)
		}
	}

	// outbox 재시도 컬럼(ALTER로 더한 컬럼)도 있어야 한다.
	var cols int
	if err := pool.QueryRow(ctx, `
		SELECT count(*) FROM information_schema.columns
		WHERE table_name = 'outbox' AND column_name IN ('attempt_count', 'next_attempt_at', 'last_error')`).Scan(&cols); err != nil {
		t.Fatalf("check outbox columns: %v", err)
	}
	if cols != 3 {
		t.Errorf("outbox retry columns = %d, want 3", cols)
	}
}

func TestNewPool_비밀번호가_틀리면_Ping이_실패하고_오류에_비밀번호가_없다(t *testing.T) {
	db := pgtest.NewDB(t)
	db.Password = "wrong-pw-xyz"
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	pool, err := postgres.NewPool(ctx, db)
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	err = pool.Ping(ctx)
	if err == nil {
		t.Fatal("Ping succeeded with wrong password")
	}
	if strings.Contains(err.Error(), "wrong-pw-xyz") {
		t.Errorf("error leaks password: %v", err)
	}
}
