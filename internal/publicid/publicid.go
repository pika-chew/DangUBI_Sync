// Package publicid는 가명 VIN(vehicle_id)에 대응하는 공개 ID를 만들고 보관한다.
//
// 공개 ID = base64url(패딩 없음)(암호학적 난수 32바이트), 43자. VIN과 아무 관계가 없는 값이라
// 공개 ID에서 VIN을 알아낼 방법이 없다. 고객 조회 모델과 API에는 가명 VIN 대신 이 값만 나간다.
//
// 대응 관계는 vehicle_public_id 테이블이 정본이다. 한 번 저장한 공개 ID는 바꾸지 않고, 이후에는 항상 DB에서 읽는다.
// key_version은 스키마 호환을 위해 남긴 컬럼으로, 난수 발급은 RandomKeyVersion(0)으로 기록한다.
package publicid

import (
	"context"
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/jackc/pgx/v5"
)

const (
	// RandomKeyVersion은 난수로 발급한 공개 ID의 key_version 값이다.
	RandomKeyVersion = 0
	// randomBytes는 공개 ID 난수 길이다. base64url로 43자가 된다.
	randomBytes = 32
	// maxAttempts는 다른 차량과 같은 값이 나왔을 때 새 난수로 다시 시도하는 횟수다(256비트 난수라 사실상 일어나지 않는다).
	maxAttempts = 3
)

// PublicID는 차량의 공개 ID와 저장된 key_version이다.
type PublicID struct {
	Value      string
	KeyVersion int
}

// Querier는 *pgxpool.Pool과 pgx.Tx가 함께 만족하는 쿼리 인터페이스다.
// 호출한 쪽이 트랜잭션 안에서 쓸지 정한다.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

// ErrCollision은 새 난수로 여러 번 다시 시도해도 다른 차량과 같은 공개 ID가 나온 경우다.
// 정상적인 난수 소스에서는 일어나지 않으며, 일어나면 난수 소스가 고장 난 것이므로 저장하지 않고 멈춘다.
var ErrCollision = errors.New("public id already used by another vehicle")

// Service는 공개 ID를 조회하고, 없으면 만들어 저장한다.
type Service struct {
	random io.Reader
	now    func() time.Time
}

// NewService는 crypto/rand를 쓰는 Service를 만든다.
func NewService() *Service {
	// DB 시각은 UTC로 저장한다.
	return &Service{random: rand.Reader, now: func() time.Time { return time.Now().UTC() }}
}

// Find는 저장된 공개 ID를 돌려준다. 없으면 found=false다.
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

// Issue는 저장된 공개 ID가 있으면 그 값을 돌려주고, 없을 때만 새로 만들어 저장한다.
// 동시에 같은 차량으로 호출돼도 먼저 저장된 값 하나만 남고, 모두 그 값을 돌려받는다.
func (s *Service) Issue(ctx context.Context, q Querier, vehicleID string) (PublicID, error) {
	if vehicleID == "" {
		return PublicID{}, errors.New("issue public id: empty vehicle id")
	}
	if id, found, err := s.Find(ctx, q, vehicleID); err != nil || found {
		return id, err
	}

	for range maxAttempts {
		value, err := s.newValue()
		if err != nil {
			return PublicID{}, fmt.Errorf("issue public id: %w", err)
		}

		// 충돌 대상을 지정하지 않아 vehicle_id·public_id 어느 UNIQUE에 걸려도 오류 없이 넘어간다.
		// 넘어갔으면 이 차량의 행을 다시 읽어 판단한다.
		var stored PublicID
		err = q.QueryRow(ctx, `
			INSERT INTO vehicle_public_id (vehicle_id, public_id, key_version, created_at)
			VALUES ($1, $2, $3, $4)
			ON CONFLICT DO NOTHING
			RETURNING public_id, key_version`,
			vehicleID, value, RandomKeyVersion, s.now(),
		).Scan(&stored.Value, &stored.KeyVersion)
		if err == nil {
			return stored, nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return PublicID{}, fmt.Errorf("issue public id: store: %w", err)
		}

		// 다른 호출이 이 차량을 먼저 저장했으면 그 값이 정본이다.
		id, found, err := s.Find(ctx, q, vehicleID)
		if err != nil {
			return PublicID{}, err
		}
		if found {
			return id, nil
		}
		// 이 차량의 행이 없는데 넣지 못했다면 다른 차량이 같은 값을 쓰고 있다. 새 난수로 다시 시도한다.
	}
	return PublicID{}, fmt.Errorf("issue public id: %w", ErrCollision)
}

func (s *Service) newValue() (string, error) {
	b := make([]byte, randomBytes)
	if _, err := io.ReadFull(s.random, b); err != nil {
		return "", fmt.Errorf("read random: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(b), nil
}
