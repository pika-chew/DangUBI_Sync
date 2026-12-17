package userevent

import (
	"errors"
	"strings"
	"testing"
	"time"
)

const validSub = "3f1c9a2e-5b7d-4e8f-a1c2-6d9e0f1a2b3c"

func body(fields map[string]string) []byte {
	m := map[string]string{
		"version":    `1`,
		"eventId":    `"0b6c2f0e-6a7e-4c1a-9a51-2a3f6f4d9e10"`,
		"eventType":  `"USER_CREATED"`,
		"sub":        `"` + validSub + `"`,
		"occurredAt": `"2026-12-09T10:00:00.123Z"`,
	}
	for k, v := range fields {
		if v == "" {
			delete(m, k)
			continue
		}
		m[k] = v
	}
	parts := make([]string, 0, len(m))
	for k, v := range m {
		parts = append(parts, `"`+k+`":`+v)
	}
	return []byte("{" + strings.Join(parts, ",") + "}")
}

func TestParse_계약에_맞는_메시지를_읽는다(t *testing.T) {
	ev, err := Parse(body(map[string]string{"extra": `"ignored"`}))
	if err != nil {
		t.Fatalf("Parse: %v", err)
	}
	want := Event{
		ID:         "0b6c2f0e-6a7e-4c1a-9a51-2a3f6f4d9e10",
		Type:       TypeUserCreated,
		Sub:        validSub,
		OccurredAt: time.Date(2026, 12, 9, 10, 0, 0, 123_000_000, time.UTC),
	}
	if ev != want {
		t.Errorf("Parse = %+v, want %+v", ev, want)
	}
}

func TestParse_차량_등록_요청도_읽는다(t *testing.T) {
	ev, err := Parse(body(map[string]string{
		"eventType":    `"VEHICLE_LINK_REQUESTED"`,
		"vehicleModel": `"아이오닉 5"`,
		"plateNumber":  `"12가3456"`,
	}))
	if err != nil || ev.Type != TypeVehicleLinkRequested || ev.VehicleModel != "아이오닉 5" || ev.PlateNumber != "12가3456" {
		t.Fatalf("Parse = %+v, %v", ev, err)
	}
}

func TestParse_형식_오류는_ErrMalformed이고_본문을_오류에_넣지_않는다(t *testing.T) {
	cases := map[string][]byte{
		"json 아님":       []byte("not json"),
		"version 없음":    body(map[string]string{"version": ""}),
		"version 2":     body(map[string]string{"version": `2`}),
		"eventId 없음":    body(map[string]string{"eventId": ""}),
		"eventId 129자":  body(map[string]string{"eventId": `"` + strings.Repeat("a", 129) + `"`}),
		"모르는 eventType": body(map[string]string{"eventType": `"USER_DELETED"`}),
		"sub uuid 아님":   body(map[string]string{"sub": `"user@example.com"`}),
		"sub 없음":        body(map[string]string{"sub": ""}),
		"occurredAt 형식": body(map[string]string{"occurredAt": `"2026-12-09 10:00"`}),
	}
	for name, b := range cases {
		_, err := Parse(b)
		if !errors.Is(err, ErrMalformed) {
			t.Errorf("%s: err = %v, want ErrMalformed", name, err)
			continue
		}
		if strings.Contains(err.Error(), "user@example.com") {
			t.Errorf("%s: error leaks body: %v", name, err)
		}
	}
}
