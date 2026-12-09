//go:build integration

package userevent_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
)

const sub = "3f1c9a2e-5b7d-4e8f-a1c2-6d9e0f1a2b3c"

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func message(eventID, eventType, sub string) []byte {
	return []byte(fmt.Sprintf(`{"version":1,"eventId":%q,"eventType":%q,"sub":%q,"occurredAt":"2026-12-09T10:00:00.000Z"}`,
		eventID, eventType, sub))
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestHandle_USER_CREATED는_사용자와_inbox를_함께_기록한다(t *testing.T) {
	pool := newPool(t)
	p := userevent.NewProcessor(pool)

	ev, outcome, err := p.Handle(context.Background(), message("evt-1", "USER_CREATED", sub))
	if err != nil {
		t.Fatalf("Handle: %v", err)
	}
	if outcome != userevent.OutcomeProcessed || ev.ID != "evt-1" {
		t.Errorf("outcome = %s, ev = %+v", outcome, ev)
	}
	if n := count(t, pool, "SELECT count(*) FROM app_user WHERE sub = $1", sub); n != 1 {
		t.Errorf("app_user rows = %d", n)
	}
	var result, eventType string
	var failure *string
	if err := pool.QueryRow(context.Background(),
		"SELECT result, event_type, failure_reason FROM user_event_inbox WHERE event_id = 'evt-1'",
	).Scan(&result, &eventType, &failure); err != nil {
		t.Fatal(err)
	}
	if result != "PROCESSED" || eventType != "USER_CREATED" || failure != nil {
		t.Errorf("inbox = %s %s %v", result, eventType, failure)
	}
}

func TestHandle_같은_eventId를_다시_받으면_아무것도_바꾸지_않는다(t *testing.T) {
	pool := newPool(t)
	p := userevent.NewProcessor(pool)
	ctx := context.Background()

	if _, _, err := p.Handle(ctx, message("evt-1", "USER_CREATED", sub)); err != nil {
		t.Fatal(err)
	}
	_, outcome, err := p.Handle(ctx, message("evt-1", "USER_CREATED", sub))
	if err != nil || outcome != userevent.OutcomeDuplicate {
		t.Fatalf("second Handle = %s, %v; want duplicate", outcome, err)
	}
	if n := count(t, pool, "SELECT count(*) FROM user_event_inbox"); n != 1 {
		t.Errorf("inbox rows = %d", n)
	}
}

func TestHandle_이미_있는_사용자에게_새_USER_CREATED가_와도_실패하지_않는다(t *testing.T) {
	pool := newPool(t)
	p := userevent.NewProcessor(pool)
	ctx := context.Background()

	for _, id := range []string{"evt-1", "evt-2"} {
		if _, outcome, err := p.Handle(ctx, message(id, "USER_CREATED", sub)); err != nil || outcome != userevent.OutcomeProcessed {
			t.Fatalf("%s: %s %v", id, outcome, err)
		}
	}
	if n := count(t, pool, "SELECT count(*) FROM app_user"); n != 1 {
		t.Errorf("app_user rows = %d, want 1", n)
	}
	if n := count(t, pool, "SELECT count(*) FROM user_event_inbox"); n != 2 {
		t.Errorf("inbox rows = %d, want 2", n)
	}
}

func TestHandle_같은_eventId가_동시에_와도_한번만_처리된다(t *testing.T) {
	pool := newPool(t)
	p := userevent.NewProcessor(pool)

	const n = 6
	outcomes := make([]userevent.Outcome, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, outcomes[i], errs[i] = p.Handle(context.Background(), message("evt-race", "USER_CREATED", sub))
		}(i)
	}
	wg.Wait()

	processed := 0
	for i := 0; i < n; i++ {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		if outcomes[i] == userevent.OutcomeProcessed {
			processed++
		}
	}
	if processed != 1 {
		t.Errorf("processed = %d, want exactly 1", processed)
	}
	if c := count(t, pool, "SELECT count(*) FROM user_event_inbox"); c != 1 {
		t.Errorf("inbox rows = %d", c)
	}
}

func TestHandle_형식_오류는_DB를_건드리지_않는다(t *testing.T) {
	pool := newPool(t)
	p := userevent.NewProcessor(pool)

	_, _, err := p.Handle(context.Background(), message("evt-1", "USER_CREATED", "not-a-uuid"))
	if !errors.Is(err, userevent.ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
	if c := count(t, pool, "SELECT count(*) FROM user_event_inbox"); c != 0 {
		t.Errorf("inbox rows = %d", c)
	}
}

func TestHandle_차량_등록_요청은_아직_일시적_오류로_남긴다(t *testing.T) {
	pool := newPool(t)
	p := userevent.NewProcessor(pool)

	_, _, err := p.Handle(context.Background(), message("evt-1", "VEHICLE_LINK_REQUESTED", sub))
	if !errors.Is(err, userevent.ErrUnsupported) || errors.Is(err, userevent.ErrMalformed) {
		t.Fatalf("err = %v, want ErrUnsupported (not malformed)", err)
	}
	if c := count(t, pool, "SELECT count(*) FROM user_event_inbox"); c != 0 {
		t.Errorf("inbox rows = %d, want 0 (nothing committed)", c)
	}
}
