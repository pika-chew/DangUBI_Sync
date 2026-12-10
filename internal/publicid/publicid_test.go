package publicid

import (
	"bytes"
	"context"
	"errors"
	"regexp"
	"testing"
)

func TestNewValue_URL에_안전한_43자이고_매번_다르다(t *testing.T) {
	s := NewService()
	seen := map[string]bool{}
	for range 100 {
		v, err := s.newValue()
		if err != nil {
			t.Fatal(err)
		}
		if len(v) != 43 || !regexp.MustCompile(`^[A-Za-z0-9_-]+$`).MatchString(v) {
			t.Fatalf("value = %q", v)
		}
		if seen[v] {
			t.Fatalf("duplicate value %q", v)
		}
		seen[v] = true
	}
}

func TestNewValue_난수를_읽지_못하면_오류다(t *testing.T) {
	s := NewService()
	s.random = bytes.NewReader(make([]byte, 10)) // 32바이트보다 짧다
	if _, err := s.newValue(); err == nil {
		t.Fatal("expected error")
	}
}

func TestIssue_빈_vehicle_id는_거부한다(t *testing.T) {
	if _, err := NewService().Issue(context.Background(), nil, ""); err == nil || errors.Is(err, ErrCollision) {
		t.Fatalf("err = %v", err)
	}
}
