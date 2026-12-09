package querymodel

import (
	"testing"
	"time"
)

func ptr(v float64) *float64 { return &v }

var kst = time.FixedZone("KST", 9*60*60)

func TestNewLinkItem_키와_시각_형식(t *testing.T) {
	item := NewLinkItem(Link{
		ID: 7, Sub: "11111111-2222-3333-4444-555555555555", VehicleID: "VIN-SECRET", PublicID: "pid",
		Version: 1, LinkedAt: time.Date(2026, 12, 9, 19, 30, 0, 123_000_000, kst),
	})
	want := LinkItem{
		PK: "USER#11111111-2222-3333-4444-555555555555", SK: "LINK#pid",
		Sub: "11111111-2222-3333-4444-555555555555", PublicID: "pid",
		LinkedAt: "2026-12-09T10:30:00.123Z", Version: 1,
	}
	if item != want {
		t.Errorf("item = %+v, want %+v", item, want)
	}
}

func TestNewReportItem과_NewLatestScoreItem_값과_반올림(t *testing.T) {
	r := Report{
		ID: 42, VehicleID: "VIN-SECRET", ReportDate: time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC),
		Score: ptr(87.456), Penalty: ptr(3.2), ScoreChange: nil,
		Today:  Tally{DistanceM: 12360, OverspeedKm: 0.04, Accel: 1, Brake: 2, Turn: 3},
		Window: Tally{DistanceM: 250_000, OverspeedKm: 1.26, Accel: 10, Brake: 20, Turn: 30},
	}

	h := NewReportItem("pid", r)
	if h.PK != "VEHICLE#pid" || h.SK != "REPORT#2026-12-08#00000000000000000042" {
		t.Errorf("history key = %s / %s", h.PK, h.SK)
	}
	if h.ReportDate != "2026-12-08" || h.ReportID != 42 || *h.Score != 87.456 {
		t.Errorf("history = %+v", h)
	}
	if h.Today != (Counts{DistanceKm: 12.4, OverspeedKm: 0, Accel: 1, Brake: 2, Turn: 3}) {
		t.Errorf("today = %+v", h.Today)
	}
	if h.Window != (Counts{DistanceKm: 250, OverspeedKm: 1.3, Accel: 10, Brake: 20, Turn: 30}) {
		t.Errorf("window = %+v", h.Window)
	}

	l := NewLatestScoreItem("pid", r)
	if l.PK != "VEHICLE#pid" || l.SK != "SCORE#LATEST" || l.ReportID != 42 {
		t.Errorf("latest key = %+v", l)
	}
	if *l.Score != 87.456 || *l.Penalty != 3.2 || l.ScoreChange != nil {
		t.Errorf("latest scores = %v %v %v", l.Score, l.Penalty, l.ScoreChange)
	}
	if l.Today != h.Today || l.Window != h.Window {
		t.Errorf("latest counts differ from history")
	}
}

func TestNewEventItem_정렬키와_과속거리(t *testing.T) {
	start := time.Date(2026, 12, 9, 1, 2, 3, 4_000_000, time.UTC)
	over := NewEventItem("pid", Event{ID: 9, Type: "OVERSPEED", StartedAt: start, EndedAt: start.Add(time.Minute), OverspeedKm: 0.36})
	if over.PK != "VEHICLE#pid" || over.SK != "EVENT#2026-12-09T01:02:03.004Z#00000000000000000009" {
		t.Errorf("key = %s / %s", over.PK, over.SK)
	}
	if over.OverspeedKm == nil || *over.OverspeedKm != 0.4 || over.EndedAt != "2026-12-09T01:03:03.004Z" {
		t.Errorf("overspeed = %+v", over)
	}

	brake := NewEventItem("pid", Event{ID: 10, Type: "BRAKE", StartedAt: start, EndedAt: start, OverspeedKm: 0})
	if brake.OverspeedKm != nil {
		t.Errorf("BRAKE has overspeedKm %v", *brake.OverspeedKm)
	}
}

func TestEventSK는_시각_다음_id_순으로_정렬된다(t *testing.T) {
	start := time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)
	a := NewEventItem("p", Event{ID: 99, StartedAt: start})
	b := NewEventItem("p", Event{ID: 100, StartedAt: start})
	c := NewEventItem("p", Event{ID: 1, StartedAt: start.Add(time.Millisecond)})
	if !(a.SK < b.SK && b.SK < c.SK) {
		t.Errorf("order: %s, %s, %s", a.SK, b.SK, c.SK)
	}
}
