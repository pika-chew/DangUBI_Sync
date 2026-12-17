//go:build integration

package publish_test

import (
	"context"
	"fmt"
	"testing"
	"time"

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
)

func TestVehicleLinkRequested_등록_정보를_PostgreSQL과_DynamoDB에_반영한다(t *testing.T) {
	e := newEnv(t)
	ctx := context.Background()
	const legacyVIN = "PSEUDO-VIN-0000"
	const vehicleModel, plateNumber = "아이오닉 5", "12가3456"
	e.trip(legacyVIN)
	e.trip(vin)
	e.trip(vin)
	p := userevent.NewProcessor(e.pool, vehiclelink.NewLinker(publicid.NewService(), 3))
	body := []byte(fmt.Sprintf(`{"version":1,"eventId":"evt-new","eventType":"VEHICLE_LINK_REQUESTED","sub":%q,"occurredAt":"2026-12-09T01:00:00Z","vehicleModel":%q,"plateNumber":%q}`,
		sub, vehicleModel, plateNumber))
	if _, outcome, err := p.Handle(ctx, body); err != nil || outcome != userevent.OutcomeProcessed {
		t.Fatalf("registration = %s, %v", outcome, err)
	}
	if _, outcome, err := p.Handle(ctx, body); err != nil || outcome != userevent.OutcomeDuplicate {
		t.Fatalf("duplicate registration = %s, %v", outcome, err)
	}
	if n := e.id(`SELECT count(*) FROM vehicle_link`); n != 1 {
		t.Fatalf("vehicle_link rows after duplicate = %d, want 1", n)
	}

	var publicID, model, plate string
	var outboxID int64
	var payloadHasMetadata bool
	if err := e.pool.QueryRow(ctx, `
		SELECT p.public_id, l.vehicle_model, l.plate_number, o.id,
		       o.payload::jsonb ? 'vehicleModel' OR o.payload::jsonb ? 'plateNumber'
		FROM vehicle_link l
		JOIN vehicle_public_id p USING (vehicle_id)
		JOIN outbox o ON o.aggregate_id = l.id AND o.event_type = 'VEHICLE_LINKED'
		WHERE l.sub = $1 AND l.vehicle_id = $2`, sub, vin,
	).Scan(&publicID, &model, &plate, &outboxID, &payloadHasMetadata); err != nil {
		t.Fatal(err)
	}
	if model != vehicleModel || plate != plateNumber || payloadHasMetadata {
		t.Fatalf("PostgreSQL metadata = %q, %q; in outbox payload = %t", model, plate, payloadHasMetadata)
	}

	legacyBody := []byte(fmt.Sprintf(`{"version":1,"eventId":"evt-legacy","eventType":"VEHICLE_LINK_REQUESTED","sub":%q,"occurredAt":"2026-12-09T01:00:00Z"}`, sub))
	if _, outcome, err := p.Handle(ctx, legacyBody); err != nil || outcome != userevent.OutcomeProcessed {
		t.Fatalf("legacy registration = %s, %v", outcome, err)
	}
	var legacyPublicID string
	var legacyModel, legacyPlate *string
	if err := e.pool.QueryRow(ctx, `
		SELECT p.public_id, l.vehicle_model, l.plate_number
		FROM vehicle_link l JOIN vehicle_public_id p USING (vehicle_id)
		WHERE l.sub = $1 AND l.vehicle_id = $2`, sub, legacyVIN,
	).Scan(&legacyPublicID, &legacyModel, &legacyPlate); err != nil {
		t.Fatal(err)
	}
	if legacyModel != nil || legacyPlate != nil {
		t.Fatal("legacy PostgreSQL metadata should be NULL")
	}

	e.drain()
	if st, _, lastErr := e.status(outboxID); st != "PUBLISHED" {
		t.Fatalf("outbox status = %s (%v)", st, lastErr)
	}
	var item, legacyItem map[string]any
	if !e.get("USER#"+sub, "LINK#"+publicID, &item) || item["vehicleModel"] != vehicleModel || item["plateNumber"] != plateNumber {
		t.Fatalf("DynamoDB link item = %v", item)
	}
	if !e.get("USER#"+sub, "LINK#"+legacyPublicID, &legacyItem) {
		t.Fatal("legacy DynamoDB link item missing")
	}
	for _, attr := range []string{"vehicleModel", "plateNumber"} {
		if _, present := legacyItem[attr]; present {
			t.Errorf("legacy DynamoDB link item includes %s", attr)
		}
	}
}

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

func TestVehicleLinked_DynamoDB_오류면_PENDING으로_남겨_다시_시도한다(t *testing.T) {
	e := newEnv(t)
	e.relay = e.relayFor(querymodel.NewWriter(ddbtest.Client(t), "no-such-table"))
	_, id := e.link(sub, vin, pid)
	e.drain()
	st, attempts, lastErr := e.status(id)
	if st != "PENDING" || attempts != 1 || lastErr == nil {
		t.Fatalf("status = %s attempts = %d err = %v", st, attempts, lastErr)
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
