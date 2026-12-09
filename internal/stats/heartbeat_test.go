package stats

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

type fakeCW struct {
	calls []*cloudwatch.PutMetricDataInput
	err   error
}

func (f *fakeCW) PutMetricData(_ context.Context, in *cloudwatch.PutMetricDataInput, _ ...func(*cloudwatch.Options)) (*cloudwatch.PutMetricDataOutput, error) {
	f.calls = append(f.calls, in)
	return &cloudwatch.PutMetricDataOutput{}, f.err
}

type fixedSource struct {
	s  Snapshot
	ok bool
}

func (f fixedSource) Latest() (Snapshot, bool) { return f.s, f.ok }

var now = time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)

func newHB(api CloudWatchAPI, src Source) *Heartbeat {
	h := NewHeartbeat(api, "DangUBI/Sync", src, time.Minute, 90*time.Second,
		slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), prometheus.NewRegistry())
	h.now = func() time.Time { return now }
	return h
}

func TestBeat_최근_지표가_있으면_Heartbeat와_outbox_지표를_보낸다(t *testing.T) {
	cw := &fakeCW{}
	h := newHB(cw, fixedSource{ok: true, s: Snapshot{
		PendingRows: 4, OldestPendingAge: 75 * time.Second, FailedRows: 2, LinkCandidates: 9, CollectedAt: now.Add(-30 * time.Second),
	}})
	if err := h.Beat(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(cw.calls) != 1 || *cw.calls[0].Namespace != "DangUBI/Sync" {
		t.Fatalf("calls = %+v", cw.calls)
	}
	got := map[string]float64{}
	for _, d := range cw.calls[0].MetricData {
		got[*d.MetricName] = *d.Value
	}
	want := map[string]float64{"Heartbeat": 1, "OutboxPendingRows": 4, "OutboxOldestPendingAgeSeconds": 75, "OutboxFailedRows": 2}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %v, want %v", k, got[k], v)
		}
	}
	if testutil.ToFloat64(h.sent) != 1 {
		t.Error("sent counter not incremented")
	}
}

func TestBeat_지표가_오래됐거나_없으면_보내지_않는다(t *testing.T) {
	for name, src := range map[string]fixedSource{
		"never collected": {ok: false},
		"stale":           {ok: true, s: Snapshot{CollectedAt: now.Add(-91 * time.Second)}},
	} {
		cw := &fakeCW{}
		h := newHB(cw, src)
		if err := h.Beat(context.Background()); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(cw.calls) != 0 {
			t.Errorf("%s: sent %d heartbeats", name, len(cw.calls))
		}
		if testutil.ToFloat64(h.skipped) != 1 {
			t.Errorf("%s: skipped counter not incremented", name)
		}
	}
}

func TestBeat_CloudWatch_오류를_돌려주고_세어_둔다(t *testing.T) {
	cw := &fakeCW{err: errors.New("throttled")}
	h := newHB(cw, fixedSource{ok: true, s: Snapshot{CollectedAt: now}})
	if err := h.Beat(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if testutil.ToFloat64(h.errors) != 1 {
		t.Error("errors counter not incremented")
	}
}
