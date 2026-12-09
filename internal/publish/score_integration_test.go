//go:build integration

package publish_test

import (
	"strings"
	"testing"

	"github.com/pika-chew/DangUBI_Sync/internal/publish"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
)

func (e *env) scoreReported(reportID int64) int64 {
	return e.outbox("VEHICLE_SCORE_REPORT", reportID, publish.EventVehicleScoreReported)
}

func TestScoreReported_연결된_차량이면_이력과_최신_점수를_쓴다(t *testing.T) {
	e := newEnv(t)
	e.link(sub, vin, pid)
	e.drain()

	r := e.report(vin, "2026-12-09", ptr(91.25), 8_000)
	id := e.scoreReported(r)
	e.drain()

	if st, _, lastErr := e.status(id); st != "PUBLISHED" {
		t.Fatalf("status = %s (%v)", st, lastErr)
	}
	var latest querymodel.LatestScoreItem
	if !e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest) || latest.ReportID != r || *latest.Score != 91.25 || latest.Today.DistanceKm != 8 {
		t.Fatalf("latest = %+v", latest)
	}
	var hist querymodel.ReportItem
	if !e.get("VEHICLE#"+pid, reportSK("2026-12-09", r), &hist) || *hist.Score != 91.25 {
		t.Fatalf("history = %+v", hist)
	}
	e.assertNoVIN(vin)
}

func TestScoreReported_연결_전_차량이면_SKIPPED이고_연결할_때_채운다(t *testing.T) {
	e := newEnv(t)
	r := e.report(vin, "2026-12-08", ptr(77), 3_000)
	id := e.scoreReported(r)
	e.drain()

	st, _, lastErr := e.status(id)
	if st != "SKIPPED" || lastErr == nil || !strings.Contains(*lastErr, "not linked") {
		t.Fatalf("status = %s (%v)", st, lastErr)
	}
	if len(e.keys()) != 0 {
		t.Fatal("items written for unlinked vehicle")
	}

	e.link(sub, vin, pid)
	e.drain()
	var latest querymodel.LatestScoreItem
	if !e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest) || latest.ReportID != r {
		t.Fatalf("latest after link = %+v", latest)
	}
}

func TestScoreReported_늦게_처리된_예전_리포트는_최신_점수를_덮지_않는다(t *testing.T) {
	e := newEnv(t)
	e.link(sub, vin, pid)
	e.drain()

	older := e.report(vin, "2026-12-08", ptr(60), 1_000)
	newer := e.report(vin, "2026-12-09", ptr(95), 2_000)
	// 새 리포트 행을 먼저 처리한다(앞 행이 재시도 대기였던 경우와 같다).
	e.scoreReported(newer)
	e.drain()
	e.scoreReported(older)
	e.drain()

	var latest querymodel.LatestScoreItem
	e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest)
	if latest.ReportID != newer || *latest.Score != 95 {
		t.Fatalf("latest = %+v, want report %d", latest, newer)
	}
	if !e.get("VEHICLE#"+pid, reportSK("2026-12-08", older), nil) {
		t.Error("older report history missing")
	}
}

func TestScoreReported_점수가_없으면_null로_쓴다(t *testing.T) {
	e := newEnv(t)
	e.link(sub, vin, pid)
	e.drain()
	r := e.report(vin, "2026-12-09", nil, 500)
	e.scoreReported(r)
	e.drain()

	var latest querymodel.LatestScoreItem
	if !e.get("VEHICLE#"+pid, "SCORE#LATEST", &latest) || latest.ReportID != r || latest.Score != nil {
		t.Fatalf("latest = %+v", latest)
	}
}

func TestScoreReported_리포트_행이_없으면_FAILED다(t *testing.T) {
	e := newEnv(t)
	id := e.scoreReported(999_999)
	e.drain()
	if st, attempts, _ := e.status(id); st != "FAILED" || attempts != 1 {
		t.Fatalf("status = %s attempts = %d", st, attempts)
	}
}
