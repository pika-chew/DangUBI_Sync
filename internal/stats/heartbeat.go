package stats

import (
	"context"
	"fmt"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch/types"
	"github.com/prometheus/client_golang/prometheus"
)

const putTimeout = 10 * time.Second

// CloudWatchAPI는 Heartbeat가 쓰는 호출이다. *cloudwatch.Client가 만족한다.
type CloudWatchAPI interface {
	PutMetricData(ctx context.Context, in *cloudwatch.PutMetricDataInput, opts ...func(*cloudwatch.Options)) (*cloudwatch.PutMetricDataOutput, error)
}

// Source는 마지막 지표를 주는 쪽이다. *Collector가 만족한다.
type Source interface {
	Latest() (Snapshot, bool)
}

// Heartbeat는 interval마다 CloudWatch에 Heartbeat=1과 outbox 지표를 보낸다.
//
// 마지막 지표가 maxAge보다 오래됐으면(DB에 닿지 못함) 아무것도 보내지 않는다. AWS 쪽 알람은
// 데이터가 없으면 장애로 보도록(treat missing data as breaching) 두어, 파드·노드·DB·네트워크 어느 쪽이
// 멈춰도 AWS에서 알 수 있게 한다.
type Heartbeat struct {
	api       CloudWatchAPI
	namespace string
	source    Source
	interval  time.Duration
	maxAge    time.Duration
	logger    *slog.Logger
	now       func() time.Time

	sent    prometheus.Counter
	skipped prometheus.Counter
	errors  prometheus.Counter
}

// NewHeartbeat는 Heartbeat를 만들고 메트릭을 reg에 등록한다. maxAge는 보통 지표 수집 주기의 두세 배다.
func NewHeartbeat(api CloudWatchAPI, namespace string, source Source, interval, maxAge time.Duration, logger *slog.Logger, reg prometheus.Registerer) *Heartbeat {
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		reg.MustRegister(c)
		return c
	}
	return &Heartbeat{
		api: api, namespace: namespace, source: source, interval: interval, maxAge: maxAge, logger: logger,
		now:     func() time.Time { return time.Now().UTC() },
		sent:    counter("dangubi_sync_heartbeat_sent_total", "Heartbeats sent to CloudWatch."),
		skipped: counter("dangubi_sync_heartbeat_skipped_total", "Heartbeats withheld because stats were stale."),
		errors:  counter("dangubi_sync_heartbeat_errors_total", "Failed CloudWatch PutMetricData calls."),
	}
}

// Run은 ctx가 끝날 때까지 interval마다 Beat를 호출한다.
func (h *Heartbeat) Run(ctx context.Context) error {
	t := time.NewTicker(h.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
		if err := h.Beat(ctx); err != nil && ctx.Err() == nil {
			h.logger.Warn("heartbeat failed", "err", err)
		}
	}
}

// Beat는 heartbeat를 한 번 보낸다. 지표가 오래됐으면 보내지 않고 nil을 돌려준다.
func (h *Heartbeat) Beat(ctx context.Context) error {
	s, ok := h.source.Latest()
	now := h.now()
	if !ok || now.Sub(s.CollectedAt) > h.maxAge {
		h.skipped.Inc()
		h.logger.Warn("heartbeat withheld: stats are stale", "collected_at", s.CollectedAt)
		return nil
	}

	ctx, cancel := context.WithTimeout(ctx, putTimeout)
	defer cancel()
	datum := func(name string, v float64, unit types.StandardUnit) types.MetricDatum {
		return types.MetricDatum{MetricName: aws.String(name), Value: aws.Float64(v), Unit: unit, Timestamp: aws.Time(now)}
	}
	_, err := h.api.PutMetricData(ctx, &cloudwatch.PutMetricDataInput{
		Namespace: aws.String(h.namespace),
		MetricData: []types.MetricDatum{
			datum("Heartbeat", 1, types.StandardUnitCount),
			datum("OutboxPendingRows", float64(s.PendingRows), types.StandardUnitCount),
			datum("OutboxOldestPendingAgeSeconds", s.OldestPendingAge.Seconds(), types.StandardUnitSeconds),
			datum("OutboxFailedRows", float64(s.FailedRows), types.StandardUnitCount),
		},
	})
	if err != nil {
		h.errors.Inc()
		return fmt.Errorf("put metric data: %w", err)
	}
	h.sent.Inc()
	return nil
}
