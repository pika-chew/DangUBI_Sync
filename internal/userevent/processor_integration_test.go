//go:build integration

package userevent_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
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

// failingIssuer는 공개 ID 발급이 실패하는 경우를 흉내 낸다.
type failingIssuer struct{}

func (failingIssuer) Issue(context.Context, publicid.Querier, string) (publicid.PublicID, error) {
	return publicid.PublicID{}, errors.New("issue failed")
}

func newProcessor(pool *pgxpool.Pool) *userevent.Processor {
	return userevent.NewProcessor(pool, vehiclelink.NewLinker(publicid.NewService(), 3))
}

func seedTrip(t *testing.T, pool *pgxpool.Pool, vin string) {
	t.Helper()
	if _, err := pool.Exec(context.Background(),
		`INSERT INTO trip (vehicle_id, tid, status, created_at, updated_at) VALUES ($1, 1, 'COMPLETED', now(), now())`, vin); err != nil {
		t.Fatal(err)
	}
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
	p := newProcessor(pool)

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
	p := newProcessor(pool)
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
	p := newProcessor(pool)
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
	p := newProcessor(pool)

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
	p := newProcessor(pool)

	_, _, err := p.Handle(context.Background(), message("evt-1", "USER_CREATED", "not-a-uuid"))
	if !errors.Is(err, userevent.ErrMalformed) {
		t.Fatalf("err = %v, want ErrMalformed", err)
	}
	if c := count(t, pool, "SELECT count(*) FROM user_event_inbox"); c != 0 {
		t.Errorf("inbox rows = %d", c)
	}
}

func TestHandle_차량_등록_요청은_차량을_연결하고_PROCESSED로_기록한다(t *testing.T) {
	pool := newPool(t)
	seedTrip(t, pool, "VIN-A")
	p := newProcessor(pool)

	_, outcome, err := p.Handle(context.Background(), message("evt-1", "VEHICLE_LINK_REQUESTED", sub))
	if err != nil || outcome != userevent.OutcomeProcessed {
		t.Fatalf("Handle = %s, %v", outcome, err)
	}
	if n := count(t, pool, "SELECT count(*) FROM vehicle_link WHERE sub = $1 AND vehicle_id = 'VIN-A'", sub); n != 1 {
		t.Errorf("vehicle_link rows = %d", n)
	}
	if n := count(t, pool, "SELECT count(*) FROM user_event_inbox WHERE result = 'PROCESSED' AND failure_reason IS NULL"); n != 1 {
		t.Errorf("inbox PROCESSED rows = %d", n)
	}
}

func TestHandle_outbox_한도를_넘으면_형식_오류로_롤백한다(t *testing.T) {
	pool := newPool(t)
	seedTrip(t, pool, "VIN-A")
	p := newProcessor(pool)
	ctx := context.Background()
	legacyBody := message("evt-1", "VEHICLE_LINK_REQUESTED", sub)
	// '<'는 outbox JSON에서 6자로 이스케이프되어 전체 한도를 넘는다.
	body := []byte(fmt.Sprintf(`%s,"vehicleModel":%q}`, legacyBody[:len(legacyBody)-1], strings.Repeat("<", 200)))

	_, _, err := p.Handle(ctx, body)
	if !errors.Is(err, userevent.ErrMalformed) || !errors.Is(err, vehiclelink.ErrPayloadTooLarge) {
		t.Fatalf("err = %v, want malformed oversized payload", err)
	}
	for _, table := range []string{"app_user", "vehicle_public_id", "vehicle_link", "outbox", "user_event_inbox"} {
		if n := count(t, pool, "SELECT count(*) FROM "+table); n != 0 {
			t.Errorf("%s rows = %d, want 0", table, n)
		}
	}
	if _, outcome, err := p.Handle(ctx, legacyBody); err != nil || outcome != userevent.OutcomeProcessed {
		t.Fatalf("corrected registration = %s, %v", outcome, err)
	}
}

func TestHandle_같은_차량_등록_요청을_다시_받으면_차량을_다시_고르지_않는다(t *testing.T) {
	pool := newPool(t)
	seedTrip(t, pool, "VIN-A")
	seedTrip(t, pool, "VIN-B")
	p := newProcessor(pool)
	ctx := context.Background()

	if _, _, err := p.Handle(ctx, message("evt-1", "VEHICLE_LINK_REQUESTED", sub)); err != nil {
		t.Fatal(err)
	}
	if _, outcome, err := p.Handle(ctx, message("evt-1", "VEHICLE_LINK_REQUESTED", sub)); err != nil || outcome != userevent.OutcomeDuplicate {
		t.Fatalf("second = %s, %v", outcome, err)
	}
	if n := count(t, pool, "SELECT count(*) FROM vehicle_link"); n != 1 {
		t.Errorf("vehicle_link rows = %d, want 1", n)
	}
}

func TestHandle_같은_차량_등록_요청이_동시에_와도_차량은_한대만_연결된다(t *testing.T) {
	pool := newPool(t)
	for _, v := range []string{"VIN-A", "VIN-B", "VIN-C"} {
		seedTrip(t, pool, v)
	}
	p := newProcessor(pool)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _, _ = p.Handle(context.Background(), message("evt-race", "VEHICLE_LINK_REQUESTED", sub))
		}()
	}
	wg.Wait()

	if n := count(t, pool, "SELECT count(*) FROM vehicle_link"); n != 1 {
		t.Errorf("vehicle_link rows = %d, want 1", n)
	}
	if n := count(t, pool, "SELECT count(*) FROM outbox"); n != 1 {
		t.Errorf("outbox rows = %d, want 1", n)
	}
}

func TestHandle_연결할_차량이_없으면_LINK_FAILED로_기록하고_메시지는_처리된_것으로_본다(t *testing.T) {
	pool := newPool(t)
	p := newProcessor(pool)

	_, outcome, err := p.Handle(context.Background(), message("evt-1", "VEHICLE_LINK_REQUESTED", sub))
	if err != nil || outcome != userevent.OutcomeLinkFailed {
		t.Fatalf("Handle = %s, %v; want link_failed", outcome, err)
	}
	var result, reason string
	if err := pool.QueryRow(context.Background(),
		"SELECT result, failure_reason FROM user_event_inbox WHERE event_id = 'evt-1'").Scan(&result, &reason); err != nil {
		t.Fatal(err)
	}
	if result != "LINK_FAILED" || reason != "NO_AVAILABLE_VEHICLE" {
		t.Errorf("inbox = %s %s", result, reason)
	}
	// LINK_FAILED여도 사용자는 남는다(가입 이벤트가 유실됐어도 사용자 기록이 생긴다).
	if n := count(t, pool, "SELECT count(*) FROM app_user"); n != 1 {
		t.Errorf("app_user rows = %d, want 1", n)
	}
}

func TestHandle_상한을_넘으면_VEHICLE_LIMIT_EXCEEDED로_기록한다(t *testing.T) {
	pool := newPool(t)
	for _, v := range []string{"VIN-A", "VIN-B", "VIN-C", "VIN-D"} {
		seedTrip(t, pool, v)
	}
	p := newProcessor(pool)
	ctx := context.Background()

	for i := 1; i <= 4; i++ {
		if _, _, err := p.Handle(ctx, message(fmt.Sprintf("evt-%d", i), "VEHICLE_LINK_REQUESTED", sub)); err != nil {
			t.Fatal(err)
		}
	}
	var reason string
	if err := pool.QueryRow(ctx, "SELECT failure_reason FROM user_event_inbox WHERE event_id = 'evt-4'").Scan(&reason); err != nil {
		t.Fatal(err)
	}
	if reason != "VEHICLE_LIMIT_EXCEEDED" {
		t.Errorf("4th reason = %s", reason)
	}
}

func TestHandle_공개ID_발급_오류는_일시적_오류이고_아무것도_커밋하지_않는다(t *testing.T) {
	pool := newPool(t)
	seedTrip(t, pool, "VIN-A")
	p := userevent.NewProcessor(pool, vehiclelink.NewLinker(failingIssuer{}, 3))

	_, _, err := p.Handle(context.Background(), message("evt-1", "VEHICLE_LINK_REQUESTED", sub))
	if err == nil || errors.Is(err, userevent.ErrMalformed) {
		t.Fatalf("err = %v, want transient error", err)
	}
	for _, table := range []string{"user_event_inbox", "app_user", "vehicle_link", "outbox"} {
		if n := count(t, pool, "SELECT count(*) FROM "+table); n != 0 {
			t.Errorf("%s rows = %d, want 0", table, n)
		}
	}
}
