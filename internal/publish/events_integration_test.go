//go:build integration

package publish_test

import (
	"testing"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/publish"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
)

func (e *env) tripEvents(tripID int64) int64 {
	return e.outbox("TRIP", tripID, publish.EventTripEventsRecorded)
}

func TestTripEventsRecorded_연결된_차량이면_그_trip의_이벤트만_쓴다(t *testing.T) {
	e := newEnv(t)
	e.link(sub, vin, pid)
	e.drain()

	trip1, mt1 := e.trip(vin)
	trip2, mt2 := e.trip(vin)
	a := e.event(trip1, mt1, vin, "ACCEL", t0.Add(time.Hour), 0)
	b := e.event(trip1, mt1, vin, "OVERSPEED", t0.Add(2*time.Hour), 2.04)
	e.event(trip2, mt2, vin, "TURN", t0.Add(3*time.Hour), 0) // 다른 trip: 이 행으로는 쓰지 않는다

	id := e.tripEvents(trip1)
	e.drain()
	if st, _, lastErr := e.status(id); st != "PUBLISHED" {
		t.Fatalf("status = %s (%v)", st, lastErr)
	}

	got := e.keys()
	want := []string{
		"VEHICLE#" + pid + " " + eventSK("2026-12-09T02:00:00.000Z", a),
		"VEHICLE#" + pid + " " + eventSK("2026-12-09T03:00:00.000Z", b),
	}
	for _, k := range want {
		if !got[k] {
			t.Errorf("missing %s", k)
		}
	}
	// 연결 항목 1 + 이 trip 이벤트 2
	if len(got) != 3 {
		t.Errorf("keys = %v", got)
	}
	var over querymodel.EventItem
	e.get("VEHICLE#"+pid, eventSK("2026-12-09T03:00:00.000Z", b), &over)
	if over.OverspeedKm == nil || *over.OverspeedKm != 2 || over.EndedAt != "2026-12-09T03:00:10.000Z" {
		t.Errorf("overspeed = %+v", over)
	}
	e.assertNoVIN(vin)
}

func TestTripEventsRecorded_연결_전_차량이면_SKIPPED이고_연결할_때_채운다(t *testing.T) {
	e := newEnv(t)
	tripID, mtID := e.trip(vin)
	ev := e.event(tripID, mtID, vin, "BRAKE", t0, 0)
	id := e.tripEvents(tripID)
	e.drain()
	if st, _, _ := e.status(id); st != "SKIPPED" {
		t.Fatalf("status = %s", st)
	}
	if len(e.keys()) != 0 {
		t.Fatal("items written for unlinked vehicle")
	}

	e.link(sub, vin, pid)
	e.drain()
	if !e.get("VEHICLE#"+pid, eventSK("2026-12-09T01:00:00.000Z", ev), nil) {
		t.Fatal("event not backfilled on link")
	}
}

func TestTripEventsRecorded_이벤트가_없는_trip도_PUBLISHED다(t *testing.T) {
	e := newEnv(t)
	e.link(sub, vin, pid)
	tripID, _ := e.trip(vin)
	id := e.tripEvents(tripID)
	e.drain()
	if st, _, _ := e.status(id); st != "PUBLISHED" {
		t.Fatalf("status = %s", st)
	}
}

func TestTripEventsRecorded_trip이_없으면_FAILED다(t *testing.T) {
	e := newEnv(t)
	id := e.tripEvents(999_999)
	e.drain()
	if st, attempts, _ := e.status(id); st != "FAILED" || attempts != 1 {
		t.Fatalf("status = %s attempts = %d", st, attempts)
	}
}
