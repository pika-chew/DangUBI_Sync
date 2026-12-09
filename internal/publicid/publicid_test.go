package publicid

import (
	"context"
	"crypto/sha256"
	"regexp"
	"testing"
)

func TestEncode_SHA256_결과는_URL에_안전한_43자다(t *testing.T) {
	sum := sha256.Sum256([]byte("VIN-PSEUDO-0042"))
	// 0xfb 0xff 바이트가 섞여야 표준 base64에서 +와 /가 나온다.
	mac := append([]byte{0xfb, 0xff, 0xfe}, sum[3:]...)

	got := Encode(mac)
	if len(got) != 43 {
		t.Errorf("len = %d, want 43", len(got))
	}
	if !regexp.MustCompile(`^[A-Za-z0-9_-]+$`).MatchString(got) {
		t.Errorf("not url-safe: %s", got)
	}
}

func TestIssue_빈_vehicle_id는_거부한다(t *testing.T) {
	s := NewService(nil)
	if _, err := s.Issue(context.Background(), nil, ""); err == nil {
		t.Fatal("expected error")
	}
}
