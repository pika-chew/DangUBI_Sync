//go:build integration

package publish_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"

	"github.com/pika-chew/DangUBI_Sync/internal/outbox"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
	"github.com/pika-chew/DangUBI_Sync/internal/publish"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel/ddbtest"
)

var t0 = time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)

// env는 PostgreSQL·DynamoDB Local과 그 위의 릴레이다.
type env struct {
	t     *testing.T
	pool  *pgxpool.Pool
	ddb   *dynamodb.Client
	table string
	relay *outbox.Relay
	seq   int64
}

func newEnv(t *testing.T) *env {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	c, table := ddbtest.NewTable(t)
	e := &env{t: t, pool: pool, ddb: c, table: table}
	e.relay = e.relayFor(querymodel.NewWriter(c, table))
	return e
}

func (e *env) relayFor(store publish.Store) *outbox.Relay {
	return outbox.NewRelay(e.pool, publish.NewHandlers(store).Map(), time.Second,
		slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), prometheus.NewRegistry())
}

func (e *env) exec(sql string, args ...any) {
	e.t.Helper()
	if _, err := e.pool.Exec(context.Background(), sql, args...); err != nil {
		e.t.Fatalf("%s: %v", strings.Fields(sql)[0:3], err)
	}
}

func (e *env) id(sql string, args ...any) int64 {
	e.t.Helper()
	var id int64
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&id); err != nil {
		e.t.Fatalf("%v", err)
	}
	return id
}

// trip은 차량의 trip과 마이크로트립 하나를 만들고 (tripID, microtripID)를 돌려준다.
func (e *env) trip(vehicleID string) (int64, int64) {
	e.t.Helper()
	e.seq++
	tripID := e.id(`INSERT INTO trip (vehicle_id, tid, status, created_at, updated_at)
		VALUES ($1, $2, 'COMPLETED', $3, $3) RETURNING id`, vehicleID, e.seq, t0)
	mtID := e.id(`INSERT INTO trip_microtrip (trip_id, idempotency_key, collected_at, created_at, updated_at)
		VALUES ($1, $2, $3, $3, $3) RETURNING id`, tripID, fmt.Sprintf("k-%d", e.seq), t0)
	return tripID, mtID
}

// event는 개별 운전 이벤트를 만든다.
func (e *env) event(tripID, mtID int64, vehicleID, typ string, startedAt time.Time, overspeedKm float64) int64 {
	e.t.Helper()
	return e.id(`INSERT INTO driving_event (trip_id, vehicle_id, event_type, first_microtrip_id, started_at, ended_at, overspeed_km, created_at)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $5) RETURNING id`,
		tripID, vehicleID, typ, mtID, startedAt, startedAt.Add(10*time.Second), overspeedKm)
}

// report는 하루 리포트를 만든다.
func (e *env) report(vehicleID, date string, score *float64, todayM int64) int64 {
	e.t.Helper()
	return e.id(`INSERT INTO vehicle_score_report (vehicle_id, report_date, score, penalty, score_change, recent_scores,
			window_segment_count, today_distance_m, today_overspeed_km, today_accel_count, today_brake_count, today_turn_count,
			window_distance_m, window_overspeed_km, window_accel_count, window_brake_count, window_turn_count, created_at, updated_at)
		VALUES ($1, $2::date, $3, 1.5, NULL, '[]', 3, $4, 0.25, 1, 2, 3, $5, 0.75, 3, 6, 9, $6, $6) RETURNING id`,
		vehicleID, date, score, todayM, todayM*3, t0)
}

// link는 공개 ID와 연결을 만들고 VEHICLE_LINKED outbox 행을 남긴다. (linkID, outboxID)를 돌려준다.
func (e *env) link(sub, vehicleID, publicID string) (int64, int64) {
	e.t.Helper()
	e.exec(`INSERT INTO app_user (sub, created_at, updated_at) VALUES ($1, $2, $2) ON CONFLICT DO NOTHING`, sub, t0)
	e.exec(`INSERT INTO vehicle_public_id (vehicle_id, public_id, key_version, created_at) VALUES ($1, $2, 1, $3)`, vehicleID, publicID, t0)
	linkID := e.id(`INSERT INTO vehicle_link (sub, vehicle_id, version, linked_at, created_at, updated_at)
		VALUES ($1, $2, 1, $3, $3, $3) RETURNING id`, sub, vehicleID, t0)
	return linkID, e.outbox("VEHICLE_LINK", linkID, publish.EventVehicleLinked)
}

// outbox는 PENDING outbox 행을 만든다.
func (e *env) outbox(aggregateType string, aggregateID int64, eventType string) int64 {
	e.t.Helper()
	return e.id(`INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload, status, created_at, updated_at)
		VALUES ($1, $2, $3, '{}', 'PENDING', $4, $4) RETURNING id`, aggregateType, aggregateID, eventType, t0)
}

// drain은 처리할 행이 없을 때까지 릴레이를 돌린다.
func (e *env) drain() {
	e.t.Helper()
	for range 1000 {
		handled, err := e.relay.ProcessOne(context.Background())
		if err != nil {
			e.t.Fatal(err)
		}
		if !handled {
			return
		}
	}
	e.t.Fatal("relay did not drain")
}

func (e *env) status(outboxID int64) (status string, attempts int, lastError *string) {
	e.t.Helper()
	if err := e.pool.QueryRow(context.Background(),
		`SELECT status, attempt_count, last_error FROM outbox WHERE id = $1`, outboxID).Scan(&status, &attempts, &lastError); err != nil {
		e.t.Fatal(err)
	}
	return
}

func (e *env) get(pk, sk string, out any) bool {
	e.t.Helper()
	return ddbtest.Get(e.t, e.ddb, e.table, pk, sk, out)
}

// keys는 테이블의 모든 "pk sk"를 돌려준다.
func (e *env) keys() map[string]bool {
	e.t.Helper()
	out := map[string]bool{}
	for _, item := range ddbtest.Items(e.t, e.ddb, e.table) {
		out[s(item["pk"])+" "+s(item["sk"])] = true
	}
	return out
}

// assertNoVIN은 어떤 항목의 어떤 값에도 가명 VIN이 없는지 확인한다.
func (e *env) assertNoVIN(vins ...string) {
	e.t.Helper()
	for _, item := range ddbtest.Items(e.t, e.ddb, e.table) {
		dump := fmt.Sprintf("%v", flatten(item))
		for _, vin := range vins {
			if strings.Contains(dump, vin) {
				e.t.Errorf("item contains VIN %q: %s", vin, dump)
			}
		}
	}
}

func s(av types.AttributeValue) string {
	if v, ok := av.(*types.AttributeValueMemberS); ok {
		return v.Value
	}
	return ""
}

func flatten(item map[string]types.AttributeValue) []string {
	var out []string
	var walk func(types.AttributeValue)
	walk = func(av types.AttributeValue) {
		switch v := av.(type) {
		case *types.AttributeValueMemberS:
			out = append(out, v.Value)
		case *types.AttributeValueMemberN:
			out = append(out, v.Value)
		case *types.AttributeValueMemberM:
			for k, x := range v.Value {
				out = append(out, k)
				walk(x)
			}
		case *types.AttributeValueMemberL:
			for _, x := range v.Value {
				walk(x)
			}
		}
	}
	for k, v := range item {
		out = append(out, k)
		walk(v)
	}
	return out
}

func ptr(v float64) *float64 { return &v }
