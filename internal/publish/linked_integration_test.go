//go:build integration

package publish_test

import (
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"testing"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/admin"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel/ddbtest"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

const (
	sub = "11111111-2222-3333-4444-555555555555"
	vin = "PSEUDO-VIN-0001"
	pid = "pid-0001"

	vehicleModel        = "아이오닉 5"
	plateNumber         = "12가3456"
	requestBase         = `{"version":1,"eventId":"evt-link","eventType":"VEHICLE_LINK_REQUESTED","sub":"` + sub + `","occurredAt":"2026-12-09T01:00:00Z"`
	requestWithMetadata = requestBase + `,"vehicleModel":"` + vehicleModel + `","plateNumber":"` + plateNumber + `"}`
)

func TestVehicleLinked_연결_항목을_쓰고_과거_리포트와_이벤트를_채운다(t *testing.T) {
	e := newEnv(t)
	tripID, mtID := e.trip(vin)
	ev1 := e.event(tripID, mtID, vin, "OVERSPEED", t0, 0.36)
	ev2 := e.event(tripID, mtID, vin, "BRAKE", t0.Add(time.Minute), 0)
	r1 := e.report(vin, "2026-12-07", ptr(80), 10_000)
	r2 := e.report(vin, "2026-12-08", ptr(85.5), 12_360)
	// 다른 차량의 기록은 채우지 않는다.
	otherTrip, otherMt := e.trip("PSEUDO-VIN-OTHER")
	e.event(otherTrip, otherMt, "PSEUDO-VIN-OTHER", "ACCEL", t0, 0)
	e.report("PSEUDO-VIN-OTHER", "2026-12-08", ptr(50), 1)

	_, outboxID := e.link(sub, vin, pid)
	e.drain()

	if st, _, lastErr := e.status(outboxID); st != "PUBLISHED" {
		t.Fatalf("status = %s (%v)", st, lastErr)
	}

	var link querymodel.LinkItem
	if !e.get("USER#"+sub, "LINK#"+pid, &link) {
		t.Fatal("link item missing")
	}
	if link.Sub != sub || link.PublicID != pid || link.Version != 1 || link.LinkedAt != "2026-12-09T01:00:00.000Z" {
		t.Errorf("link = %+v", link)
	}

	var latest querymodel.LatestScoreItem
	if !e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest) || latest.ReportID != r2 || *latest.Score != 85.5 {
		t.Fatalf("latest = %+v", latest)
	}
	if latest.Today.DistanceKm != 12.4 || latest.Window.DistanceKm != 37.1 || *latest.Penalty != 1.5 {
		t.Errorf("latest values = %+v", latest)
	}

	want := map[string]bool{
		"USER#" + sub + " LINK#" + pid:                                    true,
		"VEHICLE#" + pid + " SCORE#LATEST":                                true,
		"VEHICLE#" + pid + " " + reportSK("2026-12-07", r1):               true,
		"VEHICLE#" + pid + " " + reportSK("2026-12-08", r2):               true,
		"VEHICLE#" + pid + " " + eventSK("2026-12-09T01:00:00.000Z", ev1): true,
		"VEHICLE#" + pid + " " + eventSK("2026-12-09T01:01:00.000Z", ev2): true,
	}
	got := e.keys()
	if len(got) != len(want) {
		t.Errorf("keys = %v, want %v", got, want)
	}
	for k := range want {
		if !got[k] {
			t.Errorf("missing %s", k)
		}
	}

	var over querymodel.EventItem
	e.get("VEHICLE#"+pid, eventSK("2026-12-09T01:00:00.000Z", ev1), &over)
	if over.Type != "OVERSPEED" || over.OverspeedKm == nil || *over.OverspeedKm != 0.4 {
		t.Errorf("overspeed event = %+v", over)
	}
	e.assertNoVIN(vin, "PSEUDO-VIN-OTHER")
}

func TestVehicleLinked_기록이_없는_차량도_연결_항목만_쓰고_PUBLISHED다(t *testing.T) {
	e := newEnv(t)
	_, outboxID := e.link(sub, vin, pid)
	e.drain()
	if st, _, _ := e.status(outboxID); st != "PUBLISHED" {
		t.Fatalf("status = %s", st)
	}
	if got := e.keys(); len(got) != 1 || !got["USER#"+sub+" LINK#"+pid] {
		t.Errorf("keys = %v", got)
	}
	assertLinkHasNoMetadata(t, e, pid)
}

func TestVehicleLinked_다시_처리해도_결과가_같다(t *testing.T) {
	e := newEnv(t)
	tripID, mtID := e.trip(vin)
	e.event(tripID, mtID, vin, "TURN", t0, 0)
	e.report(vin, "2026-12-08", ptr(70), 5_000)
	linkID, first := e.link(sub, vin, pid)
	e.drain()
	before := e.keys()

	// 같은 연결 이벤트가 다시 발행된 경우(예: DynamoDB 재구축).
	again := e.outbox("VEHICLE_LINK_REPLAY", linkID, "VEHICLE_LINKED")
	e.drain()
	for _, id := range []int64{first, again} {
		if st, _, _ := e.status(id); st != "PUBLISHED" {
			t.Fatalf("outbox %d status = %s", id, st)
		}
	}
	after := e.keys()
	if len(after) != len(before) {
		t.Errorf("keys changed: %v -> %v", before, after)
	}
}

func TestVehicleLinked_연결_행이_없으면_재시도_없이_FAILED다(t *testing.T) {
	e := newEnv(t)
	id := e.outbox("VEHICLE_LINK", 999_999, "VEHICLE_LINKED")
	e.drain()
	st, attempts, lastErr := e.status(id)
	if st != "FAILED" || attempts != 1 || lastErr == nil {
		t.Fatalf("status = %s attempts = %d err = %v", st, attempts, lastErr)
	}
	if len(e.keys()) != 0 {
		t.Error("items written for missing link")
	}
}

func TestVehicleLinked_DynamoDB_오류_뒤에도_등록_정보를_같은_차량에_발행한다(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	e.trip(vin)
	e.trip(vin)
	e.trip("PSEUDO-VIN-0000")
	p := userevent.NewProcessor(e.pool, vehiclelink.NewLinker(publicid.NewService(), 3))
	if _, outcome, err := p.Handle(ctx, []byte(requestWithMetadata)); err != nil || outcome != userevent.OutcomeProcessed {
		t.Fatalf("registration = %s, %v", outcome, err)
	}
	var id int64
	var publicID, payload string
	if err := e.pool.QueryRow(ctx, `
		SELECT o.id, p.public_id, o.payload
		FROM vehicle_link l
		JOIN vehicle_public_id p USING (vehicle_id)
		JOIN outbox o ON o.aggregate_id = l.id AND o.event_type = 'VEHICLE_LINKED'
		WHERE l.sub = $1 AND l.vehicle_id = $2`, sub, vin,
	).Scan(&id, &publicID, &payload); err != nil {
		t.Fatal(err)
	}
	var metadata vehiclelink.Metadata
	if err := json.Unmarshal([]byte(payload), &metadata); err != nil || metadata.VehicleModel != vehicleModel || metadata.PlateNumber != plateNumber {
		t.Fatalf("outbox metadata = %+v, %v", metadata, err)
	}

	workingRelay := e.relay
	e.relay = e.relayFor(querymodel.NewWriter(ddbtest.Client(t), "no-such-table"))
	e.drain()
	st, attempts, lastErr := e.status(id)
	if st != "PENDING" || attempts != 1 || lastErr == nil {
		t.Fatalf("status = %s attempts = %d err = %v", st, attempts, lastErr)
	}
	if _, outcome, err := p.Handle(ctx, []byte(requestWithMetadata)); err != nil || outcome != userevent.OutcomeDuplicate {
		t.Fatalf("duplicate registration = %s, %v", outcome, err)
	}
	if n := e.id(`SELECT count(*) FROM vehicle_link`); n != 1 {
		t.Fatalf("vehicle_link rows = %d, want 1", n)
	}
	if n := e.id(`SELECT count(*) FROM outbox WHERE event_type = 'VEHICLE_LINKED'`); n != 1 {
		t.Fatalf("VEHICLE_LINKED rows = %d, want 1", n)
	}

	// DynamoDB가 복구되고 다음 재시도 시각이 지난 상황.
	e.relay = workingRelay
	e.exec(`UPDATE outbox SET next_attempt_at = NULL WHERE id = $1`, id)
	e.drain()
	if st, attempts, lastErr := e.status(id); st != "PUBLISHED" || attempts != 2 || lastErr != nil {
		t.Fatalf("after retry: status = %s attempts = %d err = %v", st, attempts, lastErr)
	}
	var item querymodel.LinkItem
	if !e.get("USER#"+sub, "LINK#"+publicID, &item) || item.VehicleModel != vehicleModel || item.PlateNumber != plateNumber {
		t.Fatalf("DynamoDB link = %+v", item)
	}
}

func TestVehicleLinked_기존_요청과_관리자_연결은_등록_정보를_생략한다(t *testing.T) {
	cases := []struct {
		name string
		body string
		args []string
	}{
		{name: "기존 메시지", body: requestBase + `}`},
		{name: "빈 문자열", body: requestBase + `,"vehicleModel":"","plateNumber":""}`},
		{name: "admin link", args: []string{"link", "--sub", sub, "--vehicle", vin}},
		{name: "admin request-link", args: []string{"request-link", "--sub", sub}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t)
			e.trip(vin)
			ctx := context.Background()
			linker := vehiclelink.NewLinker(publicid.NewService(), 3)
			p := userevent.NewProcessor(e.pool, linker)
			if c.body != "" {
				if _, outcome, err := p.Handle(ctx, []byte(c.body)); err != nil || outcome != userevent.OutcomeProcessed {
					t.Fatalf("registration = %s, %v", outcome, err)
				}
			} else {
				cmd, err := admin.Parse(c.args)
				if err != nil {
					t.Fatal(err)
				}
				runner := &admin.Runner{DB: e.pool, Linker: linker, Events: p, Out: io.Discard, Logger: slog.Default()}
				if err := runner.Run(ctx, cmd); err != nil {
					t.Fatal(err)
				}
			}

			var publicID string
			var hasMetadata bool
			if err := e.pool.QueryRow(ctx, `
				SELECT p.public_id, o.payload::jsonb ?| ARRAY['vehicleModel', 'plateNumber']
				FROM vehicle_link l
				JOIN vehicle_public_id p USING (vehicle_id)
				JOIN outbox o ON o.aggregate_id = l.id AND o.event_type = 'VEHICLE_LINKED'
				WHERE l.sub = $1 AND l.vehicle_id = $2`, sub, vin,
			).Scan(&publicID, &hasMetadata); err != nil {
				t.Fatal(err)
			}
			if hasMetadata {
				t.Error("outbox payload includes empty metadata")
			}
			e.drain()
			assertLinkHasNoMetadata(t, e, publicID)
		})
	}
}

func assertLinkHasNoMetadata(t *testing.T, e *env, publicID string) {
	t.Helper()
	var item map[string]any
	if !e.get("USER#"+sub, "LINK#"+publicID, &item) {
		t.Fatal("DynamoDB link item missing")
	}
	for _, attr := range []string{"vehicleModel", "plateNumber"} {
		if _, present := item[attr]; present {
			t.Errorf("DynamoDB link item includes %s", attr)
		}
	}
}

func reportSK(date string, id int64) string {
	return "REPORT#" + date + "#" + pad(id)
}

func eventSK(startedAt string, id int64) string {
	return "EVENT#" + startedAt + "#" + pad(id)
}

func pad(id int64) string {
	b := []byte("00000000000000000000")
	for i := len(b) - 1; id > 0; i-- {
		b[i] = byte('0' + id%10)
		id /= 10
	}
	return string(b)
}
