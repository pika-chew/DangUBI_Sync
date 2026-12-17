// Package vehiclelink는 사용자에게 차량을 연결한다.
//
// 연결은 되돌릴 수 없다(vehicle_link.vehicle_id UNIQUE, 차량 제거 기능 없음). 그래서 연결 하나는
// 공개 ID 발급, vehicle_link, outbox VEHICLE_LINKED를 호출한 쪽의 트랜잭션 하나에 함께 기록한다.
// SQS 차량 등록 요청(자동 선택)과 개발자용 관리 명령(VIN 지정)이 같은 경로를 쓴다.
package vehiclelink

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"

	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
)

// 모든 연결을 한 줄로 세우는 트랜잭션 advisory lock 키("DUBILNK").
// 후보 선택과 사용자별 상한 검사가 동시 연결 사이에서 엇갈리지 않게 한다. 연결은 드물어서 직렬화 비용이 작다.
const linkLockKey int64 = 0x4455_4249_4c4e_4b

// outbox 값 (CronJob 스키마의 outbox 주석과 README 계약).
const (
	outboxAggregateType = "VEHICLE_LINK"
	outboxEventType     = "VEHICLE_LINKED"
	outboxStatusPending = "PENDING"
	initialLinkVersion  = 1
	maxPayloadChars     = 1024
)

// ErrPayloadTooLarge는 직렬화한 VEHICLE_LINKED payload가 outbox 컬럼에 들어가지 않는 경우다.
var ErrPayloadTooLarge = fmt.Errorf("VEHICLE_LINKED payload exceeds %d characters", maxPayloadChars)

// FailureReason은 다시 시도해도 결과가 같은 연결 실패 사유다. user_event_inbox.failure_reason에 기록한다.
type FailureReason string

const (
	// NoAvailableVehicle은 연결할 수 있는 차량이 남아 있지 않은 경우다.
	NoAvailableVehicle FailureReason = "NO_AVAILABLE_VEHICLE"
	// VehicleLimitExceeded는 사용자가 이미 상한만큼 차량을 연결한 경우다.
	VehicleLimitExceeded FailureReason = "VEHICLE_LIMIT_EXCEEDED"
	// VehicleNotFound는 지정한 차량이 trip에 없는 경우다(관리 명령에서만).
	VehicleNotFound FailureReason = "VEHICLE_NOT_FOUND"
	// VehicleAlreadyLinked는 지정한 차량이 이미 연결된 경우다(관리 명령에서만).
	VehicleAlreadyLinked FailureReason = "VEHICLE_ALREADY_LINKED"
)

// Result는 연결 결과다. Failure가 비어 있으면 연결된 것이다.
type Result struct {
	Failure   FailureReason
	LinkID    int64
	VehicleID string // 가명 VIN. 프라이빗 쪽 로그·관리 명령에만 쓴다
	PublicID  publicid.PublicID
	LinkedAt  time.Time
}

// Linked는 연결에 성공했는지 알려 준다.
func (r Result) Linked() bool { return r.Failure == "" }

// Metadata는 차량 등록 요청에서 받은 VEHICLE_LINKED의 선택 필드다.
type Metadata struct {
	VehicleModel string `json:"vehicleModel,omitempty"`
	PlateNumber  string `json:"plateNumber,omitempty"`
}

// Issuer는 차량의 공개 ID를 발급한다. *publicid.Service가 만족한다.
type Issuer interface {
	Issue(ctx context.Context, q publicid.Querier, vehicleID string) (publicid.PublicID, error)
}

// Linker는 차량을 고르고 연결을 기록한다.
type Linker struct {
	issuer             Issuer
	maxVehiclesPerUser int
	now                func() time.Time
}

// NewLinker는 Linker를 만든다. maxVehiclesPerUser는 사용자당 연결 상한이다.
func NewLinker(issuer Issuer, maxVehiclesPerUser int) *Linker {
	return &Linker{
		issuer:             issuer,
		maxVehiclesPerUser: maxVehiclesPerUser,
		now:                func() time.Time { return time.Now().UTC() },
	}
}

// LinkAuto는 연결할 차량을 자동으로 골라 sub에 연결한다.
// 후보는 trip에 주행 기록이 있고 아직 연결되지 않은 차량이며, 주행 기록(trip 수)이 많은 차량부터 고른다.
// 커밋은 호출한 쪽이 한다. ErrPayloadTooLarge는 요청 형식 오류이며, 오류가 나면 트랜잭션을 롤백한다.
func (l *Linker) LinkAuto(ctx context.Context, tx pgx.Tx, sub string, metadata Metadata) (Result, error) {
	return l.link(ctx, tx, sub, "", metadata)
}

// LinkVehicle은 지정한 차량을 sub에 연결한다(시연 준비용 관리 명령).
// 상한, 이미 연결된 차량, trip에 없는 차량 규칙은 자동 연결과 같다.
func (l *Linker) LinkVehicle(ctx context.Context, tx pgx.Tx, sub, vehicleID string) (Result, error) {
	if vehicleID == "" {
		return Result{}, errors.New("link vehicle: empty vehicle id")
	}
	return l.link(ctx, tx, sub, vehicleID, Metadata{})
}

func (l *Linker) link(ctx context.Context, tx pgx.Tx, sub, requestedVehicle string, metadata Metadata) (Result, error) {
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, linkLockKey); err != nil {
		return Result{}, fmt.Errorf("link lock: %w", err)
	}
	// DB는 TIMESTAMP(3)라 밀리초로 반올림한다. 미리 잘라 두어 outbox payload의 linkedAt과 DB 값이 같게 한다.
	now := l.now().Truncate(time.Millisecond)

	// 가입 이벤트보다 차량 등록 요청이 먼저 처리돼도 연결할 수 있게 사용자를 만든다.
	if _, err := tx.Exec(ctx, `
		INSERT INTO app_user (sub, created_at, updated_at) VALUES ($1, $2, $2)
		ON CONFLICT (sub) DO NOTHING`, sub, now); err != nil {
		return Result{}, fmt.Errorf("ensure app_user: %w", err)
	}

	var linked int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM vehicle_link WHERE sub = $1`, sub).Scan(&linked); err != nil {
		return Result{}, fmt.Errorf("count links: %w", err)
	}
	if linked >= l.maxVehiclesPerUser {
		return Result{Failure: VehicleLimitExceeded}, nil
	}

	vehicleID, failure, err := l.chooseVehicle(ctx, tx, requestedVehicle)
	if err != nil || failure != "" {
		return Result{Failure: failure}, err
	}

	// 실패하면 일시적 오류로 올려 전체를 롤백한다.
	pid, err := l.issuer.Issue(ctx, tx, vehicleID)
	if err != nil {
		return Result{}, fmt.Errorf("issue public id: %w", err)
	}
	payload, err := linkedPayload(sub, pid.Value, now, initialLinkVersion, metadata)
	if err != nil {
		return Result{}, err
	}

	res := Result{VehicleID: vehicleID, PublicID: pid, LinkedAt: now}
	if err := tx.QueryRow(ctx, `
		INSERT INTO vehicle_link (sub, vehicle_id, version, linked_at, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $4, $4)
		RETURNING id`,
		sub, vehicleID, initialLinkVersion, now,
	).Scan(&res.LinkID); err != nil {
		return Result{}, fmt.Errorf("insert vehicle_link: %w", err)
	}

	if _, err := tx.Exec(ctx, `
		INSERT INTO outbox (aggregate_type, aggregate_id, event_type, payload, status, attempt_count, created_at, updated_at)
		VALUES ($1, $2, $3, $4, $5, 0, $6, $6)`,
		outboxAggregateType, res.LinkID, outboxEventType, payload, outboxStatusPending, now); err != nil {
		return Result{}, fmt.Errorf("insert outbox: %w", err)
	}
	return res, nil
}

// chooseVehicle은 연결할 차량을 정한다. requested가 비어 있으면 자동으로 고른다.
func (l *Linker) chooseVehicle(ctx context.Context, tx pgx.Tx, requested string) (string, FailureReason, error) {
	if requested == "" {
		var vehicleID string
		err := tx.QueryRow(ctx, `
			SELECT t.vehicle_id
			FROM trip t
			WHERE NOT EXISTS (SELECT 1 FROM vehicle_link l WHERE l.vehicle_id = t.vehicle_id)
			GROUP BY t.vehicle_id
			ORDER BY count(*) DESC, t.vehicle_id
			LIMIT 1`).Scan(&vehicleID)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", NoAvailableVehicle, nil
		}
		if err != nil {
			return "", "", fmt.Errorf("choose vehicle: %w", err)
		}
		return vehicleID, "", nil
	}

	var inTrip, alreadyLinked bool
	if err := tx.QueryRow(ctx, `
		SELECT EXISTS (SELECT 1 FROM trip WHERE vehicle_id = $1),
		       EXISTS (SELECT 1 FROM vehicle_link WHERE vehicle_id = $1)`, requested,
	).Scan(&inTrip, &alreadyLinked); err != nil {
		return "", "", fmt.Errorf("check vehicle: %w", err)
	}
	switch {
	case alreadyLinked:
		return "", VehicleAlreadyLinked, nil
	case !inTrip:
		return "", VehicleNotFound, nil
	}
	return requested, "", nil
}

// linkedPayload는 README 계약의 VEHICLE_LINKED payload를 만든다. 가명 VIN을 넣지 않는다.
func linkedPayload(sub, publicID string, linkedAt time.Time, version int64, metadata Metadata) (string, error) {
	b, err := json.Marshal(struct {
		Sub      string `json:"sub"`
		PublicID string `json:"publicId"`
		LinkedAt string `json:"linkedAt"`
		Version  int64  `json:"version"`
		Metadata
	}{
		Sub:      sub,
		PublicID: publicID,
		LinkedAt: linkedAt.UTC().Format("2006-01-02T15:04:05.000Z"),
		Version:  version,
		Metadata: metadata,
	})
	if err != nil {
		return "", fmt.Errorf("encode outbox payload: %w", err)
	}
	// VARCHAR(1024)는 직렬화한 JSON의 바이트 수가 아니라 문자 수를 제한한다.
	if utf8.RuneCount(b) > maxPayloadChars {
		return "", ErrPayloadTooLarge
	}
	return string(b), nil
}
