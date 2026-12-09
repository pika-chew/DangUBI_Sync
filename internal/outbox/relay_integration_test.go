//go:build integration

package outbox

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
)

var t0 = time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func newRelay(pool *pgxpool.Pool, handlers map[string]Handler) *Relay {
	r := NewRelay(pool, handlers, time.Second, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), prometheus.NewRegistry())
	r.now = func() time.Time { return t0 }
	return r
}

// insertRow는 outbox 행을 넣고 id를 돌려준다.
func insertRow(t *testing.T, pool *pgxpool.Pool, eventType string, aggregateID int64, status string) int64 {
	t.Helper()
	var id int64
	if err := pool.QueryRow(context.Background(), `
		INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload, status, created_at, updated_at)
		VALUES ('TEST', $1, $2, '{}', $3, $4, $4) RETURNING id`,
		aggregateID, eventType, status, t0.Add(-time.Hour)).Scan(&id); err != nil {
		t.Fatal(err)
	}
	return id
}

type rowState struct {
	Status      string
	Attempts    int
	LastError   *string
	NextAttempt *time.Time
	PublishedAt *time.Time
}

func state(t *testing.T, pool *pgxpool.Pool, id int64) rowState {
	t.Helper()
	var s rowState
	if err := pool.QueryRow(context.Background(), `
		SELECT status, attempt_count, last_error, next_attempt_at, published_at FROM outbox WHERE id = $1`, id,
	).Scan(&s.Status, &s.Attempts, &s.LastError, &s.NextAttempt, &s.PublishedAt); err != nil {
		t.Fatal(err)
	}
	return s
}

func processAll(t *testing.T, r *Relay) int {
	t.Helper()
	n := 0
	for {
		handled, err := r.ProcessOne(context.Background())
		if err != nil {
			t.Fatalf("ProcessOne: %v", err)
		}
		if !handled {
			return n
		}
		n++
	}
}

func ok() Handler {
	return HandlerFunc(func(context.Context, pgx.Tx, Row) (Result, error) { return Published(), nil })
}

func TestRelay_처리기가_성공하면_PUBLISHED다(t *testing.T) {
	pool := newPool(t)
	id := insertRow(t, pool, "VEHICLE_LINKED", 1, StatusPending)

	processAll(t, newRelay(pool, map[string]Handler{"VEHICLE_LINKED": ok()}))

	s := state(t, pool, id)
	if s.Status != StatusPublished || s.Attempts != 1 || s.LastError != nil || s.NextAttempt != nil {
		t.Errorf("state = %+v", s)
	}
	if s.PublishedAt == nil || !s.PublishedAt.Equal(t0) {
		t.Errorf("published_at = %v, want %s", s.PublishedAt, t0)
	}
}

func TestRelay_TRIP_STARTED와_TRIP_COMPLETED는_SKIPPED로_넘긴다(t *testing.T) {
	pool := newPool(t)
	started := insertRow(t, pool, "TRIP_STARTED", 1, StatusPending)
	completed := insertRow(t, pool, "TRIP_COMPLETED", 1, StatusPending)

	processAll(t, newRelay(pool, nil))

	for _, id := range []int64{started, completed} {
		s := state(t, pool, id)
		if s.Status != StatusSkipped || s.LastError == nil || !strings.HasPrefix(*s.LastError, "skipped:") || s.PublishedAt != nil {
			t.Errorf("row %d = %+v", id, s)
		}
	}
}

func TestRelay_모르는_이벤트_종류는_재시도_없이_FAILED로_남긴다(t *testing.T) {
	pool := newPool(t)
	id := insertRow(t, pool, "BRAND_NEW_EVENT", 1, StatusPending)

	processAll(t, newRelay(pool, nil))

	s := state(t, pool, id)
	if s.Status != StatusFailed || s.Attempts != 1 || s.LastError == nil || !strings.Contains(*s.LastError, "BRAND_NEW_EVENT") {
		t.Errorf("state = %+v", s)
	}
}

func TestRelay_영구_오류는_바로_FAILED다(t *testing.T) {
	pool := newPool(t)
	id := insertRow(t, pool, "VEHICLE_LINKED", 1, StatusPending)
	h := HandlerFunc(func(context.Context, pgx.Tx, Row) (Result, error) {
		return Result{}, Permanent(errors.New("payload is not json"))
	})

	processAll(t, newRelay(pool, map[string]Handler{"VEHICLE_LINKED": h}))

	if s := state(t, pool, id); s.Status != StatusFailed || s.Attempts != 1 || !strings.Contains(*s.LastError, "not json") {
		t.Errorf("state = %+v", s)
	}
}

func TestRelay_일시적_오류는_대기시간_뒤에_다시_처리하고_10번째에_FAILED다(t *testing.T) {
	pool := newPool(t)
	id := insertRow(t, pool, "VEHICLE_LINKED", 1, StatusPending)
	var calls atomic.Int32
	h := HandlerFunc(func(context.Context, pgx.Tx, Row) (Result, error) {
		calls.Add(1)
		return Result{}, errors.New("dynamodb throttled")
	})
	r := newRelay(pool, map[string]Handler{"VEHICLE_LINKED": h})
	now := t0
	r.now = func() time.Time { return now }

	processAll(t, r)
	s := state(t, pool, id)
	if s.Status != StatusPending || s.Attempts != 1 || s.NextAttempt == nil || !s.NextAttempt.Equal(t0.Add(10*time.Second)) {
		t.Fatalf("after 1st failure = %+v", s)
	}

	// 대기 시간이 지나기 전에는 다시 잡지 않는다.
	now = t0.Add(9 * time.Second)
	if n := processAll(t, r); n != 0 {
		t.Fatalf("reclaimed before next_attempt_at: %d", n)
	}

	for attempt := 2; attempt <= MaxAttempts; attempt++ {
		now = *state(t, pool, id).NextAttempt
		if n := processAll(t, r); n != 1 {
			t.Fatalf("attempt %d: processed %d rows", attempt, n)
		}
	}
	s = state(t, pool, id)
	if s.Status != StatusFailed || s.Attempts != MaxAttempts || !strings.Contains(*s.LastError, "gave up after 10 attempts") {
		t.Errorf("final state = %+v", s)
	}
	if calls.Load() != MaxAttempts {
		t.Errorf("handler calls = %d, want %d", calls.Load(), MaxAttempts)
	}
}

func TestRelay_재시도_뒤_성공하면_PUBLISHED이고_오류_기록을_지운다(t *testing.T) {
	pool := newPool(t)
	id := insertRow(t, pool, "VEHICLE_LINKED", 1, StatusPending)
	fail := true
	h := HandlerFunc(func(context.Context, pgx.Tx, Row) (Result, error) {
		if fail {
			return Result{}, errors.New("timeout")
		}
		return Published(), nil
	})
	r := newRelay(pool, map[string]Handler{"VEHICLE_LINKED": h})
	now := t0
	r.now = func() time.Time { return now }

	processAll(t, r)
	fail, now = false, t0.Add(time.Minute)
	processAll(t, r)

	if s := state(t, pool, id); s.Status != StatusPublished || s.Attempts != 2 || s.LastError != nil || s.NextAttempt != nil {
		t.Errorf("state = %+v", s)
	}
}

func TestRelay_처리기가_실패하면_처리기의_DB_쓰기만_되돌리고_상태는_기록한다(t *testing.T) {
	pool := newPool(t)
	id := insertRow(t, pool, "VEHICLE_LINKED", 1, StatusPending)
	h := HandlerFunc(func(ctx context.Context, tx pgx.Tx, _ Row) (Result, error) {
		if _, err := tx.Exec(ctx, `INSERT INTO app_user (sub, created_at, updated_at) VALUES (gen_random_uuid(), now(), now())`); err != nil {
			return Result{}, err
		}
		return Result{}, errors.New("publish failed after db write")
	})

	processAll(t, newRelay(pool, map[string]Handler{"VEHICLE_LINKED": h}))

	var users int
	if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM app_user`).Scan(&users); err != nil {
		t.Fatal(err)
	}
	if users != 0 {
		t.Errorf("handler write survived: app_user rows = %d", users)
	}
	if s := state(t, pool, id); s.Status != StatusPending || s.Attempts != 1 {
		t.Errorf("state = %+v", s)
	}
}

func TestRelay_PENDING이_아닌_행은_건드리지_않고_id_순서로_처리한다(t *testing.T) {
	pool := newPool(t)
	insertRow(t, pool, "VEHICLE_LINKED", 100, StatusPublished)
	insertRow(t, pool, "VEHICLE_LINKED", 101, StatusFailed)
	insertRow(t, pool, "VEHICLE_LINKED", 102, StatusSkipped)
	var order []int64
	h := HandlerFunc(func(_ context.Context, _ pgx.Tx, row Row) (Result, error) {
		order = append(order, row.AggregateID)
		return Published(), nil
	})
	for _, agg := range []int64{1, 2, 3} {
		insertRow(t, pool, "VEHICLE_LINKED", agg, StatusPending)
	}

	processAll(t, newRelay(pool, map[string]Handler{"VEHICLE_LINKED": h}))

	if fmt.Sprint(order) != "[1 2 3]" {
		t.Errorf("order = %v, want [1 2 3]", order)
	}
}

func TestRelay_릴레이가_동시에_여러개_떠도_행마다_한번만_처리한다(t *testing.T) {
	pool := newPool(t)
	const rows = 40
	for i := 0; i < rows; i++ {
		insertRow(t, pool, "VEHICLE_LINKED", int64(i), StatusPending)
	}
	var mu sync.Mutex
	seen := map[int64]int{}
	h := HandlerFunc(func(_ context.Context, _ pgx.Tx, row Row) (Result, error) {
		time.Sleep(2 * time.Millisecond)
		mu.Lock()
		seen[row.ID]++
		mu.Unlock()
		return Published(), nil
	})

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			r := newRelay(pool, map[string]Handler{"VEHICLE_LINKED": h})
			for {
				handled, err := r.ProcessOne(context.Background())
				if err != nil {
					t.Errorf("ProcessOne: %v", err)
					return
				}
				if !handled {
					return
				}
			}
		}()
	}
	wg.Wait()

	if len(seen) != rows {
		t.Errorf("handled %d distinct rows, want %d", len(seen), rows)
	}
	for id, n := range seen {
		if n != 1 {
			t.Errorf("row %d handled %d times", id, n)
		}
	}
}

func TestRelay_Run은_종료_신호에_멈춘다(t *testing.T) {
	pool := newPool(t)
	insertRow(t, pool, "TRIP_STARTED", 1, StatusPending)
	r := newRelay(pool, nil)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()

	deadline := time.Now().Add(5 * time.Second)
	for {
		var pending int
		if err := pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE status = 'PENDING'`).Scan(&pending); err != nil {
			t.Fatal(err)
		}
		if pending == 0 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("row not processed by Run")
		}
		time.Sleep(20 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("Run did not stop")
	}
}
