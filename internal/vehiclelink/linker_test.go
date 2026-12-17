package vehiclelink

import (
	"errors"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestLinkedPayload_직렬화된_문자_수로_한도를_검사한다(t *testing.T) {
	const sub = "11111111-2222-3333-4444-555555555555"
	publicID := strings.Repeat("a", 43)
	linkedAt := time.Unix(0, 0)
	base, err := linkedPayload(sub, publicID, linkedAt, 1, Metadata{VehicleModel: "가"})
	if err != nil {
		t.Fatal(err)
	}
	model := strings.Repeat("가", maxPayloadChars-utf8.RuneCountInString(base)+1)
	payload, err := linkedPayload(sub, publicID, linkedAt, 1, Metadata{VehicleModel: model})
	if err != nil || utf8.RuneCountInString(payload) != maxPayloadChars || !strings.Contains(payload, model) {
		t.Fatalf("payload length = %d, err = %v", utf8.RuneCountInString(payload), err)
	}
	if _, err := linkedPayload(sub, publicID, linkedAt, 1, Metadata{VehicleModel: model + "가"}); !errors.Is(err, ErrPayloadTooLarge) {
		t.Fatalf("oversized payload error = %v", err)
	}
}
