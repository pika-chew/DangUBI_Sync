//go:build integration

package querymodel_test

import (
	"context"
	"testing"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel/ddbtest"
)

func ptr(v float64) *float64 { return &v }

func newWriter(t *testing.T) (*querymodel.Writer, func(pk, sk string, out any) bool) {
	t.Helper()
	c, table := ddbtest.NewTable(t)
	return querymodel.NewWriter(c, table), func(pk, sk string, out any) bool {
		return ddbtest.Get(t, c, table, pk, sk, out)
	}
}

func report(id int64, score float64) querymodel.Report {
	return querymodel.Report{
		ID: id, ReportDate: time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC), Score: ptr(score),
		Today: querymodel.Tally{DistanceM: 1000}, Window: querymodel.Tally{DistanceM: 2000},
	}
}

func TestPutLatestScore_오래된_리포트는_새_점수를_덮지_않는다(t *testing.T) {
	ctx := context.Background()
	w, get := newWriter(t)

	if err := w.PutLatestScore(ctx, querymodel.NewLatestScoreItem("pid", report(5, 80))); err != nil {
		t.Fatal(err)
	}
	// 늦게 도착한 오래된 리포트: 오류 없이 무시한다.
	if err := w.PutLatestScore(ctx, querymodel.NewLatestScoreItem("pid", report(4, 10))); err != nil {
		t.Fatalf("stale write should be ignored, got %v", err)
	}
	var got querymodel.LatestScoreItem
	if !get("VEHICLE#pid", "SCORE#LATEST", &got) || got.ReportID != 5 || *got.Score != 80 {
		t.Fatalf("latest = %+v", got)
	}

	if err := w.PutLatestScore(ctx, querymodel.NewLatestScoreItem("pid", report(6, 90))); err != nil {
		t.Fatal(err)
	}
	get("VEHICLE#pid", "SCORE#LATEST", &got)
	if got.ReportID != 6 || *got.Score != 90 {
		t.Fatalf("latest after newer = %+v", got)
	}
	// 같은 리포트를 다시 써도 성공이다.
	if err := w.PutLatestScore(ctx, querymodel.NewLatestScoreItem("pid", report(6, 90))); err != nil {
		t.Fatal(err)
	}
}

func TestPutLatestScore_점수가_없으면_NULL로_쓴다(t *testing.T) {
	ctx := context.Background()
	w, get := newWriter(t)
	r := report(1, 0)
	r.Score = nil
	if err := w.PutLatestScore(ctx, querymodel.NewLatestScoreItem("pid", r)); err != nil {
		t.Fatal(err)
	}
	var got querymodel.LatestScoreItem
	if !get("VEHICLE#pid", "SCORE#LATEST", &got) || got.Score != nil {
		t.Fatalf("latest = %+v", got)
	}
}

func TestPutLink_version이_클_때만_덮어쓴다(t *testing.T) {
	ctx := context.Background()
	w, get := newWriter(t)
	link := querymodel.Link{Sub: "s", PublicID: "pid", Version: 2, LinkedAt: time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)}

	if err := w.PutLink(ctx, querymodel.NewLinkItem(link)); err != nil {
		t.Fatal(err)
	}
	old := link
	old.Version = 1
	old.LinkedAt = old.LinkedAt.Add(-time.Hour)
	if err := w.PutLink(ctx, querymodel.NewLinkItem(old)); err != nil {
		t.Fatalf("older version should be ignored, got %v", err)
	}
	var got querymodel.LinkItem
	if !get("USER#s", "LINK#pid", &got) || got.Version != 2 || got.LinkedAt != "2026-12-09T00:00:00.000Z" {
		t.Fatalf("link = %+v", got)
	}
}

func TestPutReports와_PutEvents_DB_값으로_덮어쓴다(t *testing.T) {
	ctx := context.Background()
	w, get := newWriter(t)

	if err := w.PutReports(ctx, []querymodel.ReportItem{querymodel.NewReportItem("pid", report(3, 70))}); err != nil {
		t.Fatal(err)
	}
	// CronJob이 리포트 행을 고친 경우: 다시 발행하면 최신 DB 값으로 맞춰진다.
	if err := w.PutReports(ctx, []querymodel.ReportItem{querymodel.NewReportItem("pid", report(3, 71))}); err != nil {
		t.Fatal(err)
	}
	var r querymodel.ReportItem
	if !get("VEHICLE#pid", "REPORT#2026-12-08#00000000000000000003", &r) || *r.Score != 71 {
		t.Fatalf("report = %+v", r)
	}

	start := time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)
	e := querymodel.Event{ID: 1, Type: "OVERSPEED", StartedAt: start, EndedAt: start, OverspeedKm: 1.2}
	for range 2 {
		if err := w.PutEvents(ctx, []querymodel.EventItem{querymodel.NewEventItem("pid", e)}); err != nil {
			t.Fatal(err)
		}
	}
	var ev querymodel.EventItem
	if !get("VEHICLE#pid", "EVENT#2026-12-09T01:00:00.000Z#00000000000000000001", &ev) || *ev.OverspeedKm != 1.2 {
		t.Fatalf("event = %+v", ev)
	}
}

func TestPutEvents_여러_묶음을_모두_쓴다(t *testing.T) {
	ctx := context.Background()
	c, table := ddbtest.NewTable(t)
	w := querymodel.NewWriter(c, table)
	start := time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)
	items := make([]querymodel.EventItem, 130)
	for i := range items {
		items[i] = querymodel.NewEventItem("pid", querymodel.Event{ID: int64(i + 1), Type: "TURN", StartedAt: start.Add(time.Duration(i) * time.Second), EndedAt: start})
	}
	if err := w.PutEvents(ctx, items); err != nil {
		t.Fatal(err)
	}
	if n := len(ddbtest.Items(t, c, table)); n != 130 {
		t.Errorf("items = %d, want 130", n)
	}
}

func TestWriter_테이블이_없으면_오류다(t *testing.T) {
	w := querymodel.NewWriter(ddbtest.Client(t), "no-such-table")
	if err := w.PutReports(context.Background(), []querymodel.ReportItem{querymodel.NewReportItem("pid", report(1, 1))}); err == nil {
		t.Fatal("expected error")
	}
}
