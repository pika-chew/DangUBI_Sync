// Package stats는 운영 지표(미발행 outbox, FAILED 수, 남은 차량 후보 수)를 주기적으로 모아
// Prometheus 게이지로 내보내고, 마지막 값을 CloudWatch heartbeat에 넘긴다.
//
// 스크레이프할 때마다 DB를 조회하지 않고 정해진 주기로 한 번만 조회한다. DB가 응답하지 않으면 게이지는
// 마지막 값을 유지하고 오류 카운터와 마지막 성공 시각으로 드러낸다.
package stats

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
)

const queryTimeout = 10 * time.Second

// Querier는 *pgxpool.Pool이 만족한다.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// Snapshot은 한 번 모은 지표다.
type Snapshot struct {
	PendingRows int64
	// OldestPendingAge는 가장 오래된 PENDING 행이 만들어진 뒤 지난 시간이다. PENDING이 없으면 0이다.
	OldestPendingAge time.Duration
	FailedRows       int64
	// LinkCandidates는 자동 배정할 수 있는(주행 기록이 있고 연결되지 않은) 차량 수다.
	LinkCandidates int64
	CollectedAt    time.Time
}

// Collector는 지표를 주기적으로 모은다.
type Collector struct {
	db       Querier
	interval time.Duration
	logger   *slog.Logger
	now      func() time.Time

	mu   sync.Mutex
	last Snapshot
	ok   bool

	pending, oldest, failed, candidates, lastSuccess prometheus.Gauge
	errors                                           prometheus.Counter
}

// NewCollector는 Collector를 만들고 메트릭을 reg에 등록한다.
func NewCollector(db Querier, interval time.Duration, logger *slog.Logger, reg prometheus.Registerer) *Collector {
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
		reg.MustRegister(g)
		return g
	}
	c := &Collector{
		db:          db,
		interval:    interval,
		logger:      logger,
		now:         func() time.Time { return time.Now().UTC() },
		pending:     gauge("dangubi_sync_outbox_pending_rows", "Outbox rows waiting to be published (PENDING)."),
		oldest:      gauge("dangubi_sync_outbox_oldest_pending_age_seconds", "Age of the oldest PENDING outbox row; 0 when none."),
		failed:      gauge("dangubi_sync_outbox_failed_rows", "Outbox rows that gave up (FAILED)."),
		candidates:  gauge("dangubi_sync_link_candidates_remaining", "Vehicles with trips that are not linked to any user yet."),
		lastSuccess: gauge("dangubi_sync_stats_last_success_timestamp_seconds", "Unix time of the last successful stats query."),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dangubi_sync_stats_errors_total", Help: "Failed stats queries.",
		}),
	}
	reg.MustRegister(c.errors)
	return c
}

// Run은 ctx가 끝날 때까지 interval마다 지표를 모은다. 시작하자마자 한 번 모은다.
func (c *Collector) Run(ctx context.Context) error {
	t := time.NewTicker(c.interval)
	defer t.Stop()
	for {
		if err := c.Collect(ctx); err != nil && ctx.Err() == nil {
			c.logger.Warn("stats query failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Collect는 지표를 한 번 모아 게이지와 Latest에 반영한다.
func (c *Collector) Collect(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, queryTimeout)
	defer cancel()

	var s Snapshot
	var oldest *time.Time
	err := c.db.QueryRow(ctx, `
		SELECT
			(SELECT count(*) FROM outbox WHERE status = 'PENDING'),
			(SELECT created_at FROM outbox WHERE status = 'PENDING' ORDER BY id LIMIT 1),
			(SELECT count(*) FROM outbox WHERE status = 'FAILED'),
			(SELECT count(DISTINCT t.vehicle_id) FROM trip t
			 WHERE NOT EXISTS (SELECT 1 FROM vehicle_link l WHERE l.vehicle_id = t.vehicle_id))`,
	).Scan(&s.PendingRows, &oldest, &s.FailedRows, &s.LinkCandidates)
	if err != nil {
		c.errors.Inc()
		return fmt.Errorf("query stats: %w", err)
	}
	s.CollectedAt = c.now()
	// created_at은 UTC로 저장한다(CronJob hibernate.jdbc.time_zone=UTC, Sync 세션 timezone=UTC).
	if oldest != nil {
		if age := s.CollectedAt.Sub(*oldest); age > 0 {
			s.OldestPendingAge = age
		}
	}

	c.pending.Set(float64(s.PendingRows))
	c.oldest.Set(s.OldestPendingAge.Seconds())
	c.failed.Set(float64(s.FailedRows))
	c.candidates.Set(float64(s.LinkCandidates))
	c.lastSuccess.Set(float64(s.CollectedAt.Unix()))

	c.mu.Lock()
	c.last, c.ok = s, true
	c.mu.Unlock()
	return nil
}

// Latest는 마지막으로 성공한 지표를 돌려준다. 아직 한 번도 성공하지 못했으면 false다.
func (c *Collector) Latest() (Snapshot, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.last, c.ok
}
