package outbox

import (
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestBackoff_10초부터_두배씩_최대_10분이고_10번까지_약_40분이다(t *testing.T) {
	want := []time.Duration{
		10 * time.Second, 20 * time.Second, 40 * time.Second, 80 * time.Second, 160 * time.Second,
		320 * time.Second, 10 * time.Minute, 10 * time.Minute, 10 * time.Minute,
	}
	var total time.Duration
	for i, w := range want {
		if got := Backoff(i + 1); got != w {
			t.Errorf("Backoff(%d) = %s, want %s", i+1, got, w)
		}
		total += w
	}
	// 1~9번째 실패 뒤 대기의 합 = 10번째 시도까지 걸리는 시간
	if total < 35*time.Minute || total > 45*time.Minute {
		t.Errorf("total wait before 10th attempt = %s, want about 40m", total)
	}
}

func TestPermanent_감싼_오류를_구분한다(t *testing.T) {
	base := errors.New("bad payload")
	if !IsPermanent(Permanent(base)) || !errors.Is(Permanent(base), base) {
		t.Error("Permanent not detected or not unwrapping")
	}
	if !IsPermanent(fmt.Errorf("wrap: %w", Permanent(base))) {
		t.Error("wrapped Permanent not detected")
	}
	if IsPermanent(base) || Permanent(nil) != nil {
		t.Error("plain error treated as permanent")
	}
}

func TestTruncate_512바이트를_넘지_않고_글자_중간에서_자르지_않는다(t *testing.T) {
	s := strings.Repeat("가", 300) // 900바이트
	got := *truncate(s)
	if len(got) > 512 || !utf8.ValidString(got) {
		t.Errorf("len = %d, valid = %v", len(got), utf8.ValidString(got))
	}
	if short := *truncate("ok"); short != "ok" {
		t.Errorf("short = %q", short)
	}
}
