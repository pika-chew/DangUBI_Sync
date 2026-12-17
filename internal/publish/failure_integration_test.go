//go:build integration

package publish_test

// 장애 검증 시나리오(README "운영과 검증 목표"): 파드 강제 종료, AWS 연결 차단, 릴레이 동시 실행, DynamoDB 재구축.

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"golang.org/x/sync/errgroup"

	"github.com/pika-chew/DangUBI_Sync/internal/outbox"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/publish"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel/ddbtest"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

// seedHistory는 연결 전 차량의 기록(리포트 n개, trip마다 이벤트 2개)을 만들고 그 outbox 행까지 남긴다.
func (e *env) seedHistory(vehicleID string, n int) {
	e.t.Helper()
	for i := range n {
		tripID, mtID := e.trip(vehicleID)
		at := t0.Add(time.Duration(i) * time.Hour)
		e.event(tripID, mtID, vehicleID, "ACCEL", at, 0)
		e.event(tripID, mtID, vehicleID, "OVERSPEED", at.Add(time.Minute), float64(i)+0.26)
		e.tripEvents(tripID)
		r := e.report(vehicleID, fmt.Sprintf("2026-11-%02d", i+1), ptr(float64(60+i)), int64(1000*(i+1)))
		e.scoreReported(r)
	}
}

// snapshot은 테이블 항목 전체를 키 순으로 정렬해 돌려준다.
func snapshot(t *testing.T, c *dynamodb.Client, table string) []map[string]any {
	t.Helper()
	var items []map[string]any
	if err := attributevalue.UnmarshalListOfMaps(ddbtest.Items(t, c, table), &items); err != nil {
		t.Fatal(err)
	}
	sort.Slice(items, func(i, j int) bool {
		return fmt.Sprint(items[i]["pk"], items[i]["sk"]) < fmt.Sprint(items[j]["pk"], items[j]["sk"])
	})
	return items
}

func (e *env) countStatus(status string) int {
	e.t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), `SELECT count(*) FROM outbox WHERE status = $1`, status).Scan(&n); err != nil {
		e.t.Fatal(err)
	}
	return n
}

// killingStore는 첫 PutEvents 때 릴레이의 DB 연결을 끊는다. 파드가 처리 도중 죽은 것과 같다.
type killingStore struct {
	publish.Store
	once sync.Once
	kill func()
}

func (k *killingStore) PutEvents(ctx context.Context, items []querymodel.EventItem) error {
	k.once.Do(k.kill)
	return k.Store.PutEvents(ctx, items)
}

func TestFailure_처리_도중_파드가_죽어도_행은_PENDING으로_남고_다음_실행이_같은_결과를_만든다(t *testing.T) {
	e := newEnv(t)
	e.seedHistory(vin, 3)
	e.drain() // 연결 전이라 모두 SKIPPED
	_, linkRow := e.link(sub, vin, pid)

	writer := querymodel.NewWriter(e.ddb, e.table)
	store := &killingStore{Store: writer, kill: func() {
		ctx := context.Background()
		// 릴레이 트랜잭션은 DynamoDB를 기다리는 동안 idle in transaction이다.
		var pids []int32
		rows, err := e.pool.Query(ctx, `SELECT pid FROM pg_stat_activity
			WHERE datname = current_database() AND state = 'idle in transaction' AND pid <> pg_backend_pid()`)
		if err != nil {
			t.Error(err)
			return
		}
		for rows.Next() {
			var pid int32
			_ = rows.Scan(&pid)
			pids = append(pids, pid)
		}
		rows.Close()
		if len(pids) != 1 {
			t.Errorf("relay backends = %v, want 1", pids)
			return
		}
		if _, err := e.pool.Exec(ctx, `SELECT pg_terminate_backend($1)`, pids[0]); err != nil {
			t.Error(err)
		}
		for range 100 {
			var alive bool
			_ = e.pool.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)`, pids[0]).Scan(&alive)
			if !alive {
				return
			}
			time.Sleep(20 * time.Millisecond)
		}
		t.Error("backend did not exit")
	}}

	dying := e.relayFor(store)
	if _, err := dying.ProcessOne(context.Background()); err == nil {
		t.Fatal("expected db error after connection was killed")
	}
	if st, attempts, _ := e.status(linkRow); st != "PENDING" || attempts != 0 {
		t.Fatalf("after kill: status = %s attempts = %d", st, attempts)
	}
	partial := len(e.keys())

	// 새 파드
	e.relay = e.relayFor(writer)
	e.drain()
	if st, _, lastErr := e.status(linkRow); st != "PUBLISHED" {
		t.Fatalf("status = %s (%v)", st, lastErr)
	}
	// 연결 1 + 최신 점수 1 + 리포트 3 + 이벤트 6
	if got := len(e.keys()); got != 11 || got < partial {
		t.Errorf("items = %d (partial before restart %d), want 11", got, partial)
	}
	e.assertNoVIN(vin)
}

func TestFailure_AWS_연결이_끊기면_재시도_대기로_두고_복구되면_발행한다(t *testing.T) {
	e := newEnv(t)
	blocked := dynamodb.New(dynamodb.Options{
		Region:           "ap-northeast-2",
		Credentials:      credentials.NewStaticCredentialsProvider("local", "local", ""),
		BaseEndpoint:     aws.String("http://127.0.0.1:1"),
		RetryMaxAttempts: 1,
	})
	e.relay = e.relayFor(querymodel.NewWriter(blocked, e.table))
	e.link(sub, vin, pid)
	e.seedHistory(vin, 2)
	e.drain()

	if n := e.countStatus("PENDING"); n != 5 {
		t.Fatalf("pending = %d, want 5 (all rows waiting to retry)", n)
	}
	if e.countStatus("FAILED")+e.countStatus("PUBLISHED") != 0 {
		t.Fatal("rows left PENDING expected while AWS is unreachable")
	}
	if len(e.keys()) != 0 {
		t.Fatal("items written while blocked")
	}

	// 연결 복구 후 대기 시간이 지난 상황
	e.relay = e.relayFor(querymodel.NewWriter(e.ddb, e.table))
	if _, err := e.pool.Exec(context.Background(), `UPDATE outbox SET next_attempt_at = NULL`); err != nil {
		t.Fatal(err)
	}
	e.drain()
	if n := e.countStatus("PUBLISHED"); n != 5 {
		t.Fatalf("published = %d, want 5", n)
	}
	var latest querymodel.LatestScoreItem
	if !e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest) || *latest.Score != 61 {
		t.Errorf("latest = %+v", latest)
	}
}

func TestFailure_릴레이_여러개가_동시에_돌아도_모든_행을_한번씩_처리하고_최신_점수가_맞다(t *testing.T) {
	e := newEnv(t)
	e.link(sub, vin, pid)
	const n = 15
	e.seedHistory(vin, n)
	e.link("22222222-2222-3333-4444-555555555555", "PSEUDO-VIN-0002", "pid-0002")
	e.seedHistory("PSEUDO-VIN-0002", 5)

	writer := querymodel.NewWriter(e.ddb, e.table)
	relays := []*outbox.Relay{e.relayFor(writer), e.relayFor(writer), e.relayFor(writer)}
	var g errgroup.Group
	for _, r := range relays {
		g.Go(func() error {
			for {
				handled, err := r.ProcessOne(context.Background())
				if err != nil || !handled {
					return err
				}
			}
		})
	}
	if err := g.Wait(); err != nil {
		t.Fatal(err)
	}
	e.drain()

	total := 2 + 2*n + 2*5
	if got := e.countStatus("PUBLISHED"); got != total {
		t.Fatalf("published = %d, want %d (pending %d, failed %d)", got, total, e.countStatus("PENDING"), e.countStatus("FAILED"))
	}
	var latest querymodel.LatestScoreItem
	e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest)
	if *latest.Score != float64(60+n-1) {
		t.Errorf("latest score = %v, want %d (newest report)", *latest.Score, 60+n-1)
	}
	// 차량1: 연결 1 + 최신 1 + 리포트 n + 이벤트 2n, 차량2: 1 + 1 + 5 + 10
	if got, want := len(e.keys()), (2+3*n)+(2+3*5); got != want {
		t.Errorf("items = %d, want %d", got, want)
	}
}

func TestFailure_DynamoDB를_비워도_VEHICLE_LINKED를_다시_돌리면_같은_항목으로_재구축된다(t *testing.T) {
	e := newEnv(t)
	e.seedHistory(vin, 3) // 연결 전 기록
	p := userevent.NewProcessor(e.pool, vehiclelink.NewLinker(publicid.NewService(), 3))
	if _, outcome, err := p.Handle(context.Background(), []byte(requestWithMetadata)); err != nil || outcome != userevent.OutcomeProcessed {
		t.Fatalf("registration = %s, %v", outcome, err)
	}
	e.drain()
	e.seedHistory(vin, 2) // 연결 후 기록
	e.drain()
	before := snapshot(t, e.ddb, e.table)
	if len(before) != 2+3*5 {
		t.Fatalf("items before = %d", len(before))
	}

	// 새 빈 테이블로 바꾸고 README의 재구축 절차를 따른다.
	c, table := ddbtest.NewTable(t)
	e.relay = e.relayFor(querymodel.NewWriter(c, table))
	tag, err := e.pool.Exec(context.Background(), `
		UPDATE outbox SET status = 'PENDING', attempt_count = 0, next_attempt_at = NULL, last_error = NULL, published_at = NULL
		WHERE event_type = 'VEHICLE_LINKED'`)
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("reset: %v (%d rows)", err, tag.RowsAffected())
	}
	e.drain()

	after := snapshot(t, c, table)
	if !reflect.DeepEqual(before, after) {
		t.Errorf("rebuilt items differ\nbefore: %v\nafter:  %v", before, after)
	}
}

func TestFailure_기록이_많은_차량도_첫_연결_채우기를_한번에_끝낸다(t *testing.T) {
	e := newEnv(t)
	const n = 5000
	tripID, _ := e.trip(vin)
	ctx := context.Background()
	// 이벤트마다 다른 microtrip이 필요하다(uk_driving_event_trip_id_event_type_first_microtrip_id).
	if _, err := e.pool.Exec(ctx, `
		INSERT INTO trip_microtrip (trip_id, idempotency_key, collected_at, created_at, updated_at)
		SELECT $1, 'bulk-' || g, $2::timestamp + g * interval '1 second', $2, $2 FROM generate_series(1, $3) g`, tripID, t0, n); err != nil {
		t.Fatal(err)
	}
	if _, err := e.pool.Exec(ctx, `
		INSERT INTO driving_event (trip_id, vehicle_id, event_type, first_microtrip_id, started_at, ended_at, overspeed_km, created_at)
		SELECT $1, $2, 'ACCEL', m.id, m.collected_at, m.collected_at, 0, $3
		FROM trip_microtrip m WHERE m.trip_id = $1 AND m.idempotency_key LIKE 'bulk-%'`, tripID, vin, t0); err != nil {
		t.Fatal(err)
	}
	for i := range 30 {
		e.report(vin, fmt.Sprintf("2026-10-%02d", i+1), ptr(float64(50+i)), 1000)
	}
	_, linkRow := e.link(sub, vin, pid)

	started := time.Now()
	handled, err := e.relay.ProcessOne(ctx)
	if err != nil || !handled {
		t.Fatalf("ProcessOne = %v, %v", handled, err)
	}
	if st, attempts, lastErr := e.status(linkRow); st != "PUBLISHED" || attempts != 1 { // 첫 시도에 끝남
		t.Fatalf("status = %s attempts = %d (%v)", st, attempts, lastErr)
	}
	if got, want := len(e.keys()), 1+1+30+n; got != want {
		t.Errorf("items = %d, want %d", got, want)
	}
	t.Logf("backfilled %d items in %s", 1+1+30+n, time.Since(started))
}
