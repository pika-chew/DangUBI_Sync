// Package outbox는 PostgreSQL outbox의 PENDING 행을 읽어 이벤트 종류별 처리기로 넘기고 결과 상태를 기록한다.
//
// 상태: PENDING → PUBLISHED(발행) / SKIPPED(보낼 대상이 아님) / FAILED(영구 오류, 모르는 종류, 재시도 한도 초과).
// 행 하나는 트랜잭션 하나에서 FOR UPDATE SKIP LOCKED로 잡고 처리하므로, 릴레이가 둘 이상 떠도 같은 행을 함께 처리하지 않는다.
// 처리기의 DB 쓰기는 savepoint 안에서 하고, 실패하면 그 쓰기만 되돌린 뒤 재시도 상태를 기록한다.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
)

// 상태 값 (CronJob 스키마의 outbox.status).
const (
	StatusPending   = "PENDING"
	StatusPublished = "PUBLISHED"
	StatusSkipped   = "SKIPPED"
	StatusFailed    = "FAILED"
)

const (
	// MaxAttempts는 일시적 오류를 재시도하는 최대 횟수다. 이 횟수째 실패하면 FAILED로 바꾼다.
	MaxAttempts = 10
	// 재시도 대기: 10초에서 시작해 두 배씩, 최대 10분. 10번째 시도까지 약 40분이 걸린다.
	firstBackoff = 10 * time.Second
	maxBackoff   = 10 * time.Minute

	// last_error 컬럼 길이(VARCHAR(512)).
	maxLastError = 512
	// 처리기 하나에 주는 최대 시간.
	handlerTimeout = 60 * time.Second
	// 행을 잡고 상태를 기록하는 데 처리기 시간 외에 더 주는 시간. 처리기가 시간을 다 써도 재시도 상태는 기록되게 한다.
	recordMargin = 15 * time.Second
	// DB 오류가 났을 때 다음 시도까지 기다리는 시간.
	dbErrorPause = 5 * time.Second
)

// Row는 처리할 outbox 행이다.
type Row struct {
	ID            int64
	AggregateType string
	AggregateID   int64
	EventType     string
	Payload       string
	AttemptCount  int
}

// Result는 처리기가 정한 결과다. Skip이면 SKIPPED로, 아니면 PUBLISHED로 기록한다.
type Result struct {
	Skip   bool
	Reason string // SKIPPED 사유. last_error에 남긴다
}

// Published는 발행 결과다.
func Published() Result { return Result{} }

// Skipped는 보낼 대상이 아니라서 넘긴 결과다.
func Skipped(reason string) Result { return Result{Skip: true, Reason: reason} }

// Handler는 이벤트 종류 하나를 처리한다. tx는 savepoint라 오류를 돌려주면 이 안의 쓰기는 되돌려진다.
// 다시 해도 같은 결과가 나오는 오류는 Permanent로 감싸 돌려준다. 그 밖의 오류는 재시도한다.
type Handler interface {
	Handle(ctx context.Context, tx pgx.Tx, row Row) (Result, error)
}

// HandlerFunc는 함수를 Handler로 쓴다.
type HandlerFunc func(ctx context.Context, tx pgx.Tx, row Row) (Result, error)

func (f HandlerFunc) Handle(ctx context.Context, tx pgx.Tx, row Row) (Result, error) {
	return f(ctx, tx, row)
}

// SkipHandler는 언제나 SKIPPED로 넘기는 처리기다.
func SkipHandler(reason string) Handler {
	return HandlerFunc(func(context.Context, pgx.Tx, Row) (Result, error) { return Skipped(reason), nil })
}

// DefaultHandlers는 이벤트 종류와 상관없이 정해 둔 처리기다.
// TRIP_STARTED·TRIP_COMPLETED는 CronJob이 더 이상 기록하지 않는 trip 시작·종료 신호로, 고객 조회 데이터가 아니다.
func DefaultHandlers() map[string]Handler {
	skip := SkipHandler("not a customer-facing event")
	return map[string]Handler{
		"TRIP_STARTED":   skip,
		"TRIP_COMPLETED": skip,
	}
}

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent는 다시 해도 결과가 같은 오류로 표시한다. 재시도 없이 FAILED로 기록한다.
func Permanent(err error) error {
	if err == nil {
		return nil
	}
	return permanentError{err}
}

// IsPermanent는 Permanent로 표시한 오류인지 알려 준다.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

// Beginner는 트랜잭션을 여는 DB 핸들이다. *pgxpool.Pool이 만족한다.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Relay는 outbox를 계속 읽어 처리한다.
type Relay struct {
	db           Beginner
	handlers     map[string]Handler
	pollInterval time.Duration
	logger       *slog.Logger
	metrics      *relayMetrics
	now          func() time.Time
	sleep        func(ctx context.Context, d time.Duration) error
}

// NewRelay는 Relay를 만들고 메트릭을 reg에 등록한다. handlers는 이벤트 종류 → 처리기이며 DefaultHandlers 위에 더해진다.
func NewRelay(db Beginner, handlers map[string]Handler, pollInterval time.Duration, logger *slog.Logger, reg prometheus.Registerer) *Relay {
	all := DefaultHandlers()
	for k, h := range handlers {
		all[k] = h
	}
	return &Relay{
		db:           db,
		handlers:     all,
		pollInterval: pollInterval,
		logger:       logger,
		metrics:      newRelayMetrics(reg),
		now:          func() time.Time { return time.Now().UTC() },
		sleep:        sleepCtx,
	}
}

// Run은 ctx가 끝날 때까지 처리할 행이 있으면 바로, 없으면 pollInterval마다 확인한다.
// 처리 중인 행은 ctx가 끝나도 마저 처리하고 상태를 기록한다.
func (r *Relay) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		handled, err := r.ProcessOne(context.WithoutCancel(ctx))
		switch {
		case err != nil:
			r.metrics.dbErrors.Inc()
			r.logger.Warn("outbox relay db error", "err", err)
			_ = r.sleep(ctx, dbErrorPause)
		case !handled:
			_ = r.sleep(ctx, r.pollInterval)
		}
	}
	return nil
}

// ProcessOne은 처리할 수 있는 PENDING 행 하나를 처리한다. 처리할 행이 없으면 false다.
// 돌려주는 오류는 행을 잡거나 상태를 기록하지 못한 DB 오류뿐이다. 처리기 오류는 행 상태로 기록한다.
func (r *Relay) ProcessOne(ctx context.Context) (bool, error) {
	ctx, cancel := context.WithTimeout(ctx, handlerTimeout+recordMargin)
	defer cancel()

	tx, err := r.db.Begin(ctx)
	if err != nil {
		return false, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	now := r.now()
	var row Row
	err = tx.QueryRow(ctx, `
		SELECT id, aggregate_type, aggregate_id, event_type, payload, attempt_count
		FROM outbox
		WHERE status = $1 AND (next_attempt_at IS NULL OR next_attempt_at <= $2)
		ORDER BY id
		LIMIT 1
		FOR UPDATE SKIP LOCKED`, StatusPending, now,
	).Scan(&row.ID, &row.AggregateType, &row.AggregateID, &row.EventType, &row.Payload, &row.AttemptCount)
	if errors.Is(err, pgx.ErrNoRows) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("claim row: %w", err)
	}

	result, handleErr := r.handle(ctx, tx, row)
	if err := r.record(ctx, tx, row, result, handleErr, now); err != nil {
		return false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return false, fmt.Errorf("commit: %w", err)
	}
	return true, nil
}

// handle은 처리기를 savepoint 안에서 실행한다. 처리기가 실패하면 savepoint까지 되돌린다.
func (r *Relay) handle(ctx context.Context, tx pgx.Tx, row Row) (Result, error) {
	h, ok := r.handlers[row.EventType]
	if !ok {
		// 조용히 버리지 않고 FAILED로 남겨 알아채게 한다. Sync를 고친 뒤 PENDING으로 되돌리면 다시 처리된다.
		return Result{}, Permanent(fmt.Errorf("unknown event type %q", row.EventType))
	}

	sp, err := tx.Begin(ctx)
	if err != nil {
		return Result{}, fmt.Errorf("savepoint: %w", err)
	}
	hctx, cancel := context.WithTimeout(ctx, handlerTimeout)
	res, err := h.Handle(hctx, sp, row)
	cancel()
	if err != nil {
		_ = sp.Rollback(ctx)
		return Result{}, err
	}
	if err := sp.Commit(ctx); err != nil {
		return Result{}, fmt.Errorf("release savepoint: %w", err)
	}
	return res, nil
}

// record는 처리 결과를 행 상태로 기록한다.
func (r *Relay) record(ctx context.Context, tx pgx.Tx, row Row, res Result, handleErr error, now time.Time) error {
	attempts := row.AttemptCount + 1
	log := r.logger.With("outbox_id", row.ID, "event_type", row.EventType, "aggregate_id", row.AggregateID, "attempt", attempts)

	var (
		status      string
		lastError   *string
		nextAttempt *time.Time
		publishedAt *time.Time
		err         error
	)
	switch {
	case handleErr == nil && !res.Skip:
		status, publishedAt = StatusPublished, &now
		log.Debug("outbox row published")
	case handleErr == nil && res.Skip:
		status, lastError = StatusSkipped, truncate("skipped: "+res.Reason)
		log.Debug("outbox row skipped", "reason", res.Reason)
	case IsPermanent(handleErr):
		status, lastError = StatusFailed, truncate(handleErr.Error())
		log.Error("outbox row failed permanently", "err", handleErr)
	case attempts >= MaxAttempts:
		status, lastError = StatusFailed, truncate(fmt.Sprintf("gave up after %d attempts: %v", attempts, handleErr))
		log.Error("outbox row failed after max attempts", "err", handleErr)
	default:
		next := now.Add(Backoff(attempts))
		status, lastError, nextAttempt = StatusPending, truncate(handleErr.Error()), &next
		log.Warn("outbox row will be retried", "err", handleErr, "next_attempt_at", next)
	}

	_, err = tx.Exec(ctx, `
		UPDATE outbox
		SET status = $2, attempt_count = $3, last_error = $4, next_attempt_at = $5,
		    published_at = COALESCE($6, published_at), updated_at = $7
		WHERE id = $1`,
		row.ID, status, attempts, lastError, nextAttempt, publishedAt, now)
	if err != nil {
		return fmt.Errorf("record outbox %d: %w", row.ID, err)
	}
	r.metrics.rows.WithLabelValues(row.EventType, metricResult(status)).Inc()
	return nil
}

func metricResult(status string) string {
	if status == StatusPending {
		return "retry"
	}
	return map[string]string{StatusPublished: "published", StatusSkipped: "skipped", StatusFailed: "failed"}[status]
}

// Backoff는 attempts번째 실패 뒤 다음 시도까지 기다릴 시간이다. 10초부터 두 배씩, 최대 10분.
func Backoff(attempts int) time.Duration {
	d := firstBackoff
	for i := 1; i < attempts && d < maxBackoff; i++ {
		d *= 2
	}
	return min(d, maxBackoff)
}

// truncate는 last_error 길이에 맞게 자른다. UTF-8 글자 중간에서 자르지 않는다.
func truncate(s string) *string {
	if len(s) > maxLastError {
		cut := maxLastError
		for cut > 0 && !utf8.RuneStart(s[cut]) {
			cut--
		}
		s = s[:cut]
	}
	return &s
}

type relayMetrics struct {
	rows     *prometheus.CounterVec
	dbErrors prometheus.Counter
}

func newRelayMetrics(reg prometheus.Registerer) *relayMetrics {
	m := &relayMetrics{
		rows: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dangubi_sync_outbox_rows_total",
			Help: "Outbox rows handled by event type and result: published, skipped, retry, failed.",
		}, []string{"event_type", "result"}),
		dbErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dangubi_sync_outbox_db_errors_total",
			Help: "Relay iterations that failed to claim or record an outbox row.",
		}),
	}
	reg.MustRegister(m.rows, m.dbErrors)
	return m
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
