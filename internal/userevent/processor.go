package userevent

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"

	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

// Outcome은 메시지 하나를 처리한 결과다. 오류 없이 돌아오면 메시지를 지워도 된다.
type Outcome string

const (
	// OutcomeProcessed는 이번에 처리해 user_event_inbox에 기록한 경우다.
	OutcomeProcessed Outcome = "processed"
	// OutcomeLinkFailed는 차량 등록 요청을 다시 해도 결과가 같은 사유로 연결하지 못한 경우다.
	// LINK_FAILED와 사유를 inbox에 기록했으므로 메시지를 지운다.
	OutcomeLinkFailed Outcome = "link_failed"
	// OutcomeDuplicate는 같은 eventId를 이미 처리한 경우다. 아무것도 바꾸지 않았다.
	OutcomeDuplicate Outcome = "duplicate"
)

// inbox result 값 (CronJob 스키마의 user_event_inbox.result).
const (
	resultProcessed  = "PROCESSED"
	resultLinkFailed = "LINK_FAILED"
)

// AutoLinker는 차량을 자동으로 골라 연결한다. *vehiclelink.Linker가 만족한다.
type AutoLinker interface {
	LinkAuto(ctx context.Context, tx pgx.Tx, sub string, metadata vehiclelink.Metadata) (vehiclelink.Result, error)
}

// Beginner는 트랜잭션을 여는 DB 핸들이다. *pgxpool.Pool이 만족한다.
type Beginner interface {
	Begin(ctx context.Context) (pgx.Tx, error)
}

// Processor는 이벤트 하나를 한 트랜잭션으로 반영한다.
// 반영과 user_event_inbox 기록을 함께 커밋하므로, 커밋 뒤 메시지 삭제에 실패해 다시 받아도 두 번 반영되지 않는다.
type Processor struct {
	db     Beginner
	linker AutoLinker
	now    func() time.Time
}

// NewProcessor는 Processor를 만든다.
func NewProcessor(db Beginner, linker AutoLinker) *Processor {
	return &Processor{db: db, linker: linker, now: func() time.Time { return time.Now().UTC() }}
}

// Handle은 메시지 본문을 처리한다.
//   - 형식 오류: ErrMalformed를 감싼 오류 (메시지를 남겨 DLQ로 보낸다)
//   - 그 밖의 오류: 일시적 오류 (메시지를 남겨 재시도한다)
func (p *Processor) Handle(ctx context.Context, body []byte) (Event, Outcome, error) {
	ev, err := Parse(body)
	if err != nil {
		return Event{}, "", err
	}
	outcome, err := p.apply(ctx, ev)
	return ev, outcome, err
}

func (p *Processor) apply(ctx context.Context, ev Event) (Outcome, error) {
	tx, err := p.db.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var seen bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS (SELECT 1 FROM user_event_inbox WHERE event_id = $1)`, ev.ID,
	).Scan(&seen); err != nil {
		return "", fmt.Errorf("check inbox: %w", err)
	}
	if seen {
		return OutcomeDuplicate, nil
	}

	now := p.now()
	outcome, result := OutcomeProcessed, resultProcessed
	var failureReason *string
	switch ev.Type {
	case TypeUserCreated:
		if err := insertUser(ctx, tx, ev.Sub, now); err != nil {
			return "", err
		}
	case TypeVehicleLinkRequested:
		// 같은 eventId가 다시 오면 위 inbox 확인에서 걸러지므로 차량을 다시 고르지 않는다.
		res, err := p.linker.LinkAuto(ctx, tx, ev.Sub, vehiclelink.Metadata{
			VehicleModel: ev.VehicleModel,
			PlateNumber:  ev.PlateNumber,
		})
		if errors.Is(err, vehiclelink.ErrPayloadTooLarge) {
			return "", fmt.Errorf("%w: %w", ErrMalformed, err)
		}
		if err != nil {
			return "", fmt.Errorf("link vehicle: %w", err)
		}
		if !res.Linked() {
			reason := string(res.Failure)
			outcome, result, failureReason = OutcomeLinkFailed, resultLinkFailed, &reason
		}
	default:
		// Parse가 막으므로 오지 않는다.
		return "", fmt.Errorf("%w: unknown eventType %q", ErrMalformed, ev.Type)
	}

	// 같은 eventId가 동시에 처리되면 늦은 쪽이 여기서 PK 충돌로 멈추고 연결까지 함께 롤백된다.
	// 먼저 커밋한 쪽의 결과만 남는다.
	_, err = tx.Exec(ctx, `
		INSERT INTO user_event_inbox (event_id, sub, event_type, result, failure_reason, processed_at)
		VALUES ($1, $2, $3, $4, $5, $6)`,
		ev.ID, ev.Sub, string(ev.Type), result, failureReason, now)
	if isUniqueViolation(err) {
		return OutcomeDuplicate, nil
	}
	if err != nil {
		return "", fmt.Errorf("record inbox: %w", err)
	}

	if err := tx.Commit(ctx); err != nil {
		if isUniqueViolation(err) {
			return OutcomeDuplicate, nil
		}
		return "", fmt.Errorf("commit: %w", err)
	}
	return outcome, nil
}

// insertUser는 app_user를 만든다. 이미 있으면 그대로 둔다(차량 등록 요청이 먼저 만들었을 수 있다).
func insertUser(ctx context.Context, tx pgx.Tx, sub string, now time.Time) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO app_user (sub, created_at, updated_at) VALUES ($1, $2, $2)
		ON CONFLICT (sub) DO NOTHING`, sub, now)
	if err != nil {
		return fmt.Errorf("insert app_user: %w", err)
	}
	return nil
}

func isUniqueViolation(err error) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505"
}
