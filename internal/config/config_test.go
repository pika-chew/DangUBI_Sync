package config

import (
	"log/slog"
	"strings"
	"testing"
	"time"
)

func envOf(m map[string]string) func(string) string {
	return func(k string) string { return m[k] }
}

func TestLoad_값이_없으면_기본값을_쓴다(t *testing.T) {
	cfg, err := Load(envOf(nil))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.HTTPAddr != ":8080" {
		t.Errorf("HTTPAddr = %q, want :8080", cfg.HTTPAddr)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %s, want 10s", cfg.ShutdownTimeout)
	}
	if cfg.LogLevel != slog.LevelInfo {
		t.Errorf("LogLevel = %s, want INFO", cfg.LogLevel)
	}
}

func TestLoad_환경변수로_값을_바꾼다(t *testing.T) {
	cfg, err := Load(envOf(map[string]string{
		"HTTP_ADDR":        ":9090",
		"SHUTDOWN_TIMEOUT": "30s",
		"LOG_LEVEL":        "debug",
	}))
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if cfg.HTTPAddr != ":9090" {
		t.Errorf("HTTPAddr = %q", cfg.HTTPAddr)
	}
	if cfg.ShutdownTimeout != 30*time.Second {
		t.Errorf("ShutdownTimeout = %s", cfg.ShutdownTimeout)
	}
	if cfg.LogLevel != slog.LevelDebug {
		t.Errorf("LogLevel = %s", cfg.LogLevel)
	}
}

func TestLoad_잘못된_값은_모두_모아_오류로_돌려준다(t *testing.T) {
	_, err := Load(envOf(map[string]string{
		"SHUTDOWN_TIMEOUT": "abc",
		"LOG_LEVEL":        "loud",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, key := range []string{"SHUTDOWN_TIMEOUT", "LOG_LEVEL"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not mention %s", err, key)
		}
	}
}

func TestLoad_종료_대기시간은_양수여야_한다(t *testing.T) {
	for _, v := range []string{"0s", "-1s"} {
		if _, err := Load(envOf(map[string]string{"SHUTDOWN_TIMEOUT": v})); err == nil {
			t.Errorf("SHUTDOWN_TIMEOUT=%s: expected error", v)
		}
	}
}
