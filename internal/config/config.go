// Package config는 환경변수에서 Sync 설정을 읽는다.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
)

const (
	envHTTPAddr        = "HTTP_ADDR"
	envShutdownTimeout = "SHUTDOWN_TIMEOUT"
	envLogLevel        = "LOG_LEVEL"

	defaultHTTPAddr        = ":8080"
	defaultShutdownTimeout = 10 * time.Second
)

// Config는 Sync 프로세스 설정이다.
type Config struct {
	// HTTPAddr는 헬스·메트릭 서버 주소다.
	HTTPAddr string
	// ShutdownTimeout은 종료 신호를 받은 뒤 진행 중인 작업을 마칠 때까지 기다리는 최대 시간이다.
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
}

// Load는 getenv로 설정을 읽는다. 값이 없으면 기본값을 쓰고, 잘못된 값은 모두 모아 하나의 오류로 돌려준다.
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		HTTPAddr:        defaultHTTPAddr,
		ShutdownTimeout: defaultShutdownTimeout,
		LogLevel:        slog.LevelInfo,
	}
	var errs []error

	if v := strings.TrimSpace(getenv(envHTTPAddr)); v != "" {
		cfg.HTTPAddr = v
	}

	if v := strings.TrimSpace(getenv(envShutdownTimeout)); v != "" {
		d, err := time.ParseDuration(v)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", envShutdownTimeout, err))
		case d <= 0:
			errs = append(errs, fmt.Errorf("%s: must be positive, got %s", envShutdownTimeout, v))
		default:
			cfg.ShutdownTimeout = d
		}
	}

	if v := strings.TrimSpace(getenv(envLogLevel)); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", envLogLevel, err))
		}
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return cfg, nil
}
