// Package publicid는 가명 VIN(vehicle_id)에 대응하는 공개 ID를 만들고 보관한다.
//
// 공개 ID = base64url(패딩 없음)(Vault Transit HMAC-SHA256(vehicle_id)), 43자.
// 고객 조회 모델과 API에는 가명 VIN 대신 이 값만 나간다.
//
// 한 번 저장한 공개 ID는 바꾸지 않는다. HMAC 키를 교체해도 이미 저장된 차량은 저장된 값을 그대로 쓰고,
// 새로 저장하는 차량만 새 키 버전으로 만든다. key_version은 어느 키로 만든 값인지 기록한다.
package publicid

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// PublicID는 차량의 공개 ID와 그 값을 만든 HMAC 키 버전이다.
type PublicID struct {
	Value      string
	KeyVersion int
}

// HMACer는 입력의 HMAC을 계산한다. 운영에서는 vault.Client다.
type HMACer interface {
	HMAC(ctx context.Context, input []byte) (keyVersion int, mac []byte, err error)
}

// Querier는 *pgxpool.Pool과 pgx.Tx가 함께 만족하는 쿼리 인터페이스다.
// 호출한 쪽이 트랜잭션 안에서 쓸지 정한다.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ErrCollision은 다른 차량이 이미 같은 공개 ID를 쓰고 있는 경우다. HMAC-SHA256에서는 사실상 일어나지 않지만,
// 일어나면 두 차량이 같은 조회 데이터를 보게 되므로 저장하지 않고 멈춘다.
var ErrCollision = errors.New("public id already used by another vehicle")

// Service는 공개 ID를 조회하고, 없으면 만들어 저장한다.
type Service struct {
	hmac HMACer
	now  func() time.Time
}

// NewService는 Service를 만든다.
func NewService(h HMACer) *Service {
	// DB 시각은 UTC로 저장한다.
	return &Service{hmac: h, now: func() time.Time { return time.Now().UTC() }}
}

// Find는 저장된 공개 ID를 돌려준다. 없으면 found=false다. Vault를 호출하지 않는다.
func (s *Service) Find(ctx context.Context, q Querier, vehicleID string) (id PublicID, found bool, err error) {
	err = q.QueryRow(ctx,
		`SELECT public_id, key_version FROM vehicle_public_id WHERE vehicle_id = $1`, vehicleID,
	).Scan(&id.Value, &id.KeyVersion)
	if errors.Is(err, pgx.ErrNoRows) {
		return PublicID{}, false, nil
	}
	if err != nil {
		return PublicID{}, false, fmt.Errorf("find public id: %w", err)
	}
	return id, true, nil
}

// Issue는 저장된 공개 ID가 있으면 그 값을 돌려주고, 없을 때만 Vault로 만들어 저장한다.
// 동시에 같은 차량으로 호출돼도 먼저 저장된 값 하나만 남고, 모두 그 값을 돌려받는다.
// Vault 호출은 저장된 값이 없을 때만 한다. Vault 오류는 일시적 오류로 보고 그대로 돌려준다.
func (s *Service) Issue(ctx context.Context, q Querier, vehicleID string) (PublicID, error) {
	if vehicleID == "" {
		return PublicID{}, errors.New("issue public id: empty vehicle id")
	}
	if id, found, err := s.Find(ctx, q, vehicleID); err != nil || found {
		return id, err
	}

	version, mac, err := s.hmac.HMAC(ctx, []byte(vehicleID))
	if err != nil {
		return PublicID{}, fmt.Errorf("issue public id: %w", err)
	}
	candidate := PublicID{Value: Encode(mac), KeyVersion: version}

	// vehicle_id 충돌(다른 호출이 먼저 저장)은 저장된 값을 정본으로 쓰기 위해 무시하고 다시 읽는다.
	// public_id 충돌은 ON CONFLICT 대상이 아니므로 unique_violation 오류로 올라온다.
	var stored PublicID
	err = q.QueryRow(ctx, `
		INSERT INTO vehicle_public_id (vehicle_id, public_id, key_version, created_at)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (vehicle_id) DO NOTHING
		RETURNING public_id, key_version`,
		vehicleID, candidate.Value, candidate.KeyVersion, s.now(),
	).Scan(&stored.Value, &stored.KeyVersion)
	switch {
	case err == nil:
		return stored, nil
	case errors.Is(err, pgx.ErrNoRows):
		id, found, err := s.Find(ctx, q, vehicleID)
		if err != nil {
			return PublicID{}, err
		}
		if !found {
			return PublicID{}, errors.New("issue public id: row vanished after conflict")
		}
		return id, nil
	case isUniqueViolation(err, "uk_vehicle_public_id_public_id"):
		return PublicID{}, fmt.Errorf("issue public id: %w", ErrCollision)
	default:
		return PublicID{}, fmt.Errorf("issue public id: store: %w", err)
	}
}

// Encode는 HMAC 바이트를 공개 ID 문자열로 바꾼다. URL·DynamoDB 키에 그대로 쓸 수 있는 base64url(패딩 없음)이다.
func Encode(mac []byte) string {
	return base64.RawURLEncoding.EncodeToString(mac)
}

func isUniqueViolation(err error, constraint string) bool {
	var pgErr *pgconn.PgError
	return errors.As(err, &pgErr) && pgErr.Code == "23505" && pgErr.ConstraintName == constraint
}
