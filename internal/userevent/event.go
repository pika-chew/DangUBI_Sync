// Package userevent는 SQS user-events.fifo의 사용자 이벤트를 받아 PostgreSQL에 반영한다.
// 메시지 형식은 README "메시지 계약"의 SQS 절이 정본이다.
package userevent

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
)

// 지원하는 메시지 형식 버전.
const schemaVersion = 1

// Type은 이벤트 종류다.
type Type string

const (
	TypeUserCreated          Type = "USER_CREATED"
	TypeVehicleLinkRequested Type = "VEHICLE_LINK_REQUESTED"
)

const maxEventIDLen = 128

// ErrMalformed는 다시 받아도 처리할 수 없는 메시지다. 메시지를 지우지 않고 DLQ로 보낸다.
var ErrMalformed = errors.New("malformed user event")

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Event는 검증을 마친 사용자 이벤트다.
type Event struct {
	ID           string
	Type         Type
	Sub          string
	OccurredAt   time.Time
	VehicleModel string
	PlateNumber  string
}

type wireEvent struct {
	Version      *int   `json:"version"`
	EventID      string `json:"eventId"`
	EventType    string `json:"eventType"`
	Sub          string `json:"sub"`
	OccurredAt   string `json:"occurredAt"`
	VehicleModel string `json:"vehicleModel"`
	PlateNumber  string `json:"plateNumber"`
}

// Parse는 메시지 본문을 검증해 Event로 바꾼다. 실패하면 ErrMalformed를 감싼 오류를 돌려준다.
// 오류 메시지에는 본문을 넣지 않는다.
func Parse(body []byte) (Event, error) {
	var w wireEvent
	if err := json.Unmarshal(body, &w); err != nil {
		return Event{}, fmt.Errorf("%w: invalid json", ErrMalformed)
	}

	switch {
	case w.Version == nil:
		return Event{}, fmt.Errorf("%w: version is required", ErrMalformed)
	case *w.Version != schemaVersion:
		return Event{}, fmt.Errorf("%w: unsupported version %d", ErrMalformed, *w.Version)
	case w.EventID == "":
		return Event{}, fmt.Errorf("%w: eventId is required", ErrMalformed)
	case len(w.EventID) > maxEventIDLen:
		return Event{}, fmt.Errorf("%w: eventId longer than %d", ErrMalformed, maxEventIDLen)
	case !uuidPattern.MatchString(w.Sub):
		return Event{}, fmt.Errorf("%w: sub must be a uuid", ErrMalformed)
	}

	t := Type(w.EventType)
	if t != TypeUserCreated && t != TypeVehicleLinkRequested {
		return Event{}, fmt.Errorf("%w: unknown eventType %q", ErrMalformed, w.EventType)
	}

	occurredAt, err := time.Parse(time.RFC3339Nano, w.OccurredAt)
	if err != nil {
		return Event{}, fmt.Errorf("%w: occurredAt must be RFC 3339", ErrMalformed)
	}

	return Event{
		ID:           w.EventID,
		Type:         t,
		Sub:          w.Sub,
		OccurredAt:   occurredAt.UTC(),
		VehicleModel: w.VehicleModel,
		PlateNumber:  w.PlateNumber,
	}, nil
}
