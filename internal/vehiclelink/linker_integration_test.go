//go:build integration

package vehiclelink_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

const (
	userA = "3f1c9a2e-5b7d-4e8f-a1c2-6d9e0f1a2b3c"
	userB = "8a2d4c6e-1f3b-4a5c-9e7d-0b2f4d6a8c1e"
)

// fakeHMAC는 Vault 대신 입력의 SHA-256을 키 버전 1로 돌려준다.
type fakeHMAC struct{ err error }

func (f fakeHMAC) HMAC(_ context.Context, input []byte) (int, []byte, error) {
	if f.err != nil {
		return 0, nil, f.err
	}
	sum := sha256.Sum256(input)
	return 1, sum[:], nil
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

// seedTrips는 차량마다 n개의 trip을 넣는다. 예: seedTrips(t, pool, map[string]int{"VIN-A": 3})
func seedTrips(t *testing.T, pool *pgxpool.Pool, trips map[string]int) {
	t.Helper()
	now := time.Now().UTC()
	for vin, n := range trips {
		for i := 0; i < n; i++ {
			if _, err := pool.Exec(context.Background(),
				`INSERT INTO trip (vehicle_id, tid, status, created_at, updated_at) VALUES ($1, $2, 'COMPLETED', $3, $3)`,
				vin, i+1, now); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func newLinker(max int, h publicid.HMACer) *vehiclelink.Linker {
	return vehiclelink.NewLinker(publicid.NewService(h), max)
}

// inTx는 fn을 트랜잭션 하나에서 실행하고 커밋한다.
func inTx(t *testing.T, pool *pgxpool.Pool, fn func(tx pgx.Tx) (vehiclelink.Result, error)) (vehiclelink.Result, error) {
	t.Helper()
	ctx := context.Background()
	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	res, err := fn(tx)
	if err != nil {
		return res, err
	}
	if err := tx.Commit(ctx); err != nil {
		t.Fatal(err)
	}
	return res, nil
}

func linkAuto(t *testing.T, pool *pgxpool.Pool, l *vehiclelink.Linker, sub string) vehiclelink.Result {
	t.Helper()
	res, err := inTx(t, pool, func(tx pgx.Tx) (vehiclelink.Result, error) { return l.LinkAuto(context.Background(), tx, sub) })
	if err != nil {
		t.Fatalf("LinkAuto: %v", err)
	}
	return res
}

func count(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestLinkAuto_주행기록이_많은_미연결_차량부터_연결한다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 1, "VIN-B": 5, "VIN-C": 3, "VIN-D": 3})
	l := newLinker(10, fakeHMAC{})

	var got []string
	for i := 0; i < 4; i++ {
		got = append(got, linkAuto(t, pool, l, userA).VehicleID)
	}
	// 같은 trip 수(VIN-C, VIN-D)는 vehicle_id 순서
	if want := "VIN-B,VIN-C,VIN-D,VIN-A"; strings.Join(got, ",") != want {
		t.Errorf("order = %v, want %s", got, want)
	}
}

func TestLinkAuto_연결은_공개ID_vehicle_link_outbox를_함께_기록하고_payload에_VIN이_없다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 1})
	l := newLinker(3, fakeHMAC{})

	res := linkAuto(t, pool, l, userA)
	if !res.Linked() || res.VehicleID != "VIN-A" || len(res.PublicID.Value) != 43 {
		t.Fatalf("result = %+v", res)
	}

	var sub string
	var version int64
	var linkedAt time.Time
	if err := pool.QueryRow(context.Background(),
		`SELECT sub::text, version, linked_at FROM vehicle_link WHERE id = $1`, res.LinkID,
	).Scan(&sub, &version, &linkedAt); err != nil {
		t.Fatal(err)
	}
	if sub != userA || version != 1 || !linkedAt.Equal(res.LinkedAt) {
		t.Errorf("vehicle_link = %s v%d %s, result linkedAt %s", sub, version, linkedAt, res.LinkedAt)
	}

	var aggType, eventType, status, payload string
	var attempts int
	if err := pool.QueryRow(context.Background(), `
		SELECT aggregate_type, event_type, status, attempt_count, payload FROM outbox WHERE aggregate_id = $1`, res.LinkID,
	).Scan(&aggType, &eventType, &status, &attempts, &payload); err != nil {
		t.Fatal(err)
	}
	if aggType != "VEHICLE_LINK" || eventType != "VEHICLE_LINKED" || status != "PENDING" || attempts != 0 {
		t.Errorf("outbox = %s %s %s %d", aggType, eventType, status, attempts)
	}
	if strings.Contains(payload, "VIN-A") {
		t.Errorf("payload leaks pseudonymized VIN: %s", payload)
	}
	var p struct {
		Sub      string `json:"sub"`
		PublicID string `json:"publicId"`
		LinkedAt string `json:"linkedAt"`
		Version  int64  `json:"version"`
	}
	if err := json.Unmarshal([]byte(payload), &p); err != nil {
		t.Fatalf("payload not json: %v", err)
	}
	wantLinkedAt := linkedAt.UTC().Format("2006-01-02T15:04:05.000Z")
	if p.Sub != userA || p.PublicID != res.PublicID.Value || p.LinkedAt != wantLinkedAt || p.Version != 1 {
		t.Errorf("payload = %+v, want linkedAt %s", p, wantLinkedAt)
	}
}

func TestLinkAuto_가입_이벤트보다_먼저_와도_사용자를_만들고_연결한다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 1})

	if res := linkAuto(t, pool, newLinker(3, fakeHMAC{}), userA); !res.Linked() {
		t.Fatalf("result = %+v", res)
	}
	if n := count(t, pool, `SELECT count(*) FROM app_user WHERE sub = $1`, userA); n != 1 {
		t.Errorf("app_user rows = %d", n)
	}
}

func TestLinkAuto_남은_차량이_없으면_NO_AVAILABLE_VEHICLE이고_아무것도_기록하지_않는다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 1})
	l := newLinker(3, fakeHMAC{})
	linkAuto(t, pool, l, userA)

	res := linkAuto(t, pool, l, userB)
	if res.Failure != vehiclelink.NoAvailableVehicle {
		t.Fatalf("failure = %q, want NO_AVAILABLE_VEHICLE", res.Failure)
	}
	if n := count(t, pool, `SELECT count(*) FROM vehicle_link`); n != 1 {
		t.Errorf("vehicle_link rows = %d, want 1", n)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox`); n != 1 {
		t.Errorf("outbox rows = %d, want 1", n)
	}
}

func TestLinkAuto_상한에_닿으면_VEHICLE_LIMIT_EXCEEDED다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 1, "VIN-B": 1, "VIN-C": 1, "VIN-D": 1})
	l := newLinker(3, fakeHMAC{})

	for i := 0; i < 3; i++ {
		if res := linkAuto(t, pool, l, userA); !res.Linked() {
			t.Fatalf("link %d: %+v", i+1, res)
		}
	}
	if res := linkAuto(t, pool, l, userA); res.Failure != vehiclelink.VehicleLimitExceeded {
		t.Fatalf("4th failure = %q, want VEHICLE_LIMIT_EXCEEDED", res.Failure)
	}
	// 다른 사용자는 남은 차량을 받는다.
	if res := linkAuto(t, pool, l, userB); !res.Linked() || res.VehicleID != "VIN-D" {
		t.Errorf("userB = %+v", res)
	}
}

func TestLinkAuto_Vault_오류면_오류를_돌려주고_롤백하면_아무것도_남지_않는다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 1})
	l := newLinker(3, fakeHMAC{err: errors.New("vault down")})

	_, err := inTx(t, pool, func(tx pgx.Tx) (vehiclelink.Result, error) { return l.LinkAuto(context.Background(), tx, userA) })
	if err == nil {
		t.Fatal("expected error")
	}
	for _, table := range []string{"app_user", "vehicle_public_id", "vehicle_link", "outbox"} {
		if n := count(t, pool, "SELECT count(*) FROM "+table); n != 0 {
			t.Errorf("%s rows = %d, want 0", table, n)
		}
	}
}

func TestLinkAuto_여러_사용자가_동시에_요청해도_같은_차량을_두번_주지_않는다(t *testing.T) {
	pool := newPool(t)
	trips := map[string]int{}
	for i := 0; i < 6; i++ {
		trips[fmt.Sprintf("VIN-%02d", i)] = 1
	}
	seedTrips(t, pool, trips)
	l := newLinker(3, fakeHMAC{})

	subs := []string{
		"00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002",
		"00000000-0000-4000-8000-000000000003", "00000000-0000-4000-8000-000000000004",
		"00000000-0000-4000-8000-000000000005", "00000000-0000-4000-8000-000000000006",
	}
	errs := make([]error, len(subs))
	var wg sync.WaitGroup
	for i, sub := range subs {
		wg.Add(1)
		go func(i int, sub string) {
			defer wg.Done()
			_, errs[i] = inTx(t, pool, func(tx pgx.Tx) (vehiclelink.Result, error) {
				return l.LinkAuto(context.Background(), tx, sub)
			})
		}(i, sub)
	}
	wg.Wait()

	for i, err := range errs {
		if err != nil {
			t.Fatalf("user %d: %v", i, err)
		}
	}
	if n := count(t, pool, `SELECT count(DISTINCT vehicle_id) FROM vehicle_link`); n != 6 {
		t.Errorf("distinct linked vehicles = %d, want 6", n)
	}
}

func TestLinkAuto_같은_사용자의_동시_요청도_상한을_넘지_않는다(t *testing.T) {
	pool := newPool(t)
	trips := map[string]int{}
	for i := 0; i < 8; i++ {
		trips[fmt.Sprintf("VIN-%02d", i)] = 1
	}
	seedTrips(t, pool, trips)
	l := newLinker(3, fakeHMAC{})

	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, _ = inTx(t, pool, func(tx pgx.Tx) (vehiclelink.Result, error) { return l.LinkAuto(context.Background(), tx, userA) })
		}()
	}
	wg.Wait()

	if n := count(t, pool, `SELECT count(*) FROM vehicle_link WHERE sub = $1`, userA); n != 3 {
		t.Errorf("links = %d, want 3", n)
	}
}

func TestLinkVehicle_지정한_차량을_연결하고_규칙은_자동_연결과_같다(t *testing.T) {
	pool := newPool(t)
	seedTrips(t, pool, map[string]int{"VIN-A": 9, "VIN-B": 1})
	l := newLinker(3, fakeHMAC{})
	link := func(sub, vin string) vehiclelink.Result {
		res, err := inTx(t, pool, func(tx pgx.Tx) (vehiclelink.Result, error) {
			return l.LinkVehicle(context.Background(), tx, sub, vin)
		})
		if err != nil {
			t.Fatalf("LinkVehicle(%s): %v", vin, err)
		}
		return res
	}

	// 자동이라면 VIN-A를 줬겠지만 지정한 VIN-B를 연결한다.
	if res := link(userA, "VIN-B"); !res.Linked() || res.VehicleID != "VIN-B" {
		t.Fatalf("VIN-B = %+v", res)
	}
	if res := link(userB, "VIN-B"); res.Failure != vehiclelink.VehicleAlreadyLinked {
		t.Errorf("already linked failure = %q", res.Failure)
	}
	if res := link(userB, "VIN-NONE"); res.Failure != vehiclelink.VehicleNotFound {
		t.Errorf("unknown vehicle failure = %q", res.Failure)
	}
	if n := count(t, pool, `SELECT count(*) FROM outbox WHERE event_type = 'VEHICLE_LINKED'`); n != 1 {
		t.Errorf("outbox rows = %d, want 1", n)
	}
}
