// Package config는 환경변수에서 Sync 설정을 읽는다.
//
// 비밀값(계정·비밀번호·토큰)은 GitOps에서 Vault → External Secrets → Secret → envFrom으로 주입한다.
// 비밀이 아닌 값(주소, 크기 제한 등)은 ConfigMap으로 주입한다. 그래서 비밀값과 일반값은 서로 다른 변수로 받고,
// 일반값 변수에 비밀값이 섞여 들어오면 시작하지 않는다.
package config

import (
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	envHTTPAddr        = "HTTP_ADDR"
	envShutdownTimeout = "SHUTDOWN_TIMEOUT"
	envLogLevel        = "LOG_LEVEL"

	// ConfigMap
	envDBURL      = "SYNC_DB_URL"
	envDBMaxConns = "SYNC_DB_MAX_CONNS"
	// Vault 비밀값
	envDBUser     = "SYNC_DB_USER"
	envDBPassword = "SYNC_DB_PASSWORD"

	defaultHTTPAddr        = ":8080"
	defaultShutdownTimeout = 10 * time.Second
	defaultDBMaxConns      = 4
)

// Config는 Sync 프로세스 설정이다.
type Config struct {
	// HTTPAddr는 헬스·메트릭 서버 주소다.
	HTTPAddr string
	// ShutdownTimeout은 종료 신호를 받은 뒤 진행 중인 작업을 마칠 때까지 기다리는 최대 시간이다.
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
	DB              DB
}

// DB는 프라이빗 PostgreSQL 접속 설정이다.
type DB struct {
	// URL은 계정 정보가 없는 접속 주소다. 예: postgres://host:5432/ubi?sslmode=disable
	URL      string
	User     string
	Password Secret
	MaxConns int32
}

// Secret은 로그·오류·fmt 출력에 값이 드러나지 않는 문자열이다. 실제 값은 Reveal로만 꺼낸다.
type Secret string

const redacted = "[REDACTED]"

func (s Secret) Reveal() string               { return string(s) }
func (s Secret) String() string               { return redacted }
func (s Secret) GoString() string             { return redacted }
func (s Secret) LogValue() slog.Value         { return slog.StringValue(redacted) }
func (s Secret) MarshalText() ([]byte, error) { return []byte(redacted), nil }

// Load는 getenv로 설정을 읽는다. 값이 없으면 기본값을 쓰고, 잘못된 값은 모두 모아 하나의 오류로 돌려준다.
// 오류 메시지에는 비밀값을 넣지 않는다.
func Load(getenv func(string) string) (Config, error) {
	cfg := Config{
		HTTPAddr:        defaultHTTPAddr,
		ShutdownTimeout: defaultShutdownTimeout,
		LogLevel:        slog.LevelInfo,
		DB:              DB{MaxConns: defaultDBMaxConns},
	}
	var errs []error
	get := func(k string) string { return strings.TrimSpace(getenv(k)) }

	if v := get(envHTTPAddr); v != "" {
		cfg.HTTPAddr = v
	}

	if v := get(envShutdownTimeout); v != "" {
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

	if v := get(envLogLevel); v != "" {
		if err := cfg.LogLevel.UnmarshalText([]byte(v)); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", envLogLevel, err))
		}
	}

	if v := get(envDBURL); v == "" {
		errs = append(errs, fmt.Errorf("%s: required", envDBURL))
	} else if err := validateDBURL(v); err != nil {
		errs = append(errs, fmt.Errorf("%s: %w", envDBURL, err))
	} else {
		cfg.DB.URL = v
	}

	if v := get(envDBMaxConns); v != "" {
		n, err := strconv.ParseInt(v, 10, 32)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s: must be a positive integer, got %q", envDBMaxConns, v))
		} else {
			cfg.DB.MaxConns = int32(n)
		}
	}

	if cfg.DB.User = get(envDBUser); cfg.DB.User == "" {
		errs = append(errs, fmt.Errorf("%s: required (Vault secret)", envDBUser))
	}
	// 비밀번호는 앞뒤 공백도 값일 수 있으므로 자르지 않는다.
	if cfg.DB.Password = Secret(getenv(envDBPassword)); cfg.DB.Password == "" {
		errs = append(errs, fmt.Errorf("%s: required (Vault secret)", envDBPassword))
	}

	if len(errs) > 0 {
		return Config{}, errors.Join(errs...)
	}
	return cfg, nil
}

// validateDBURL은 postgres URL 형식인지, 계정 정보가 들어 있지 않은지 확인한다.
// 오류에는 URL 원문을 넣지 않는다(실수로 비밀번호가 들어 있을 수 있다).
func validateDBURL(raw string) error {
	u, err := url.Parse(raw)
	if err != nil {
		return errors.New("not a valid URL")
	}
	if u.Scheme != "postgres" && u.Scheme != "postgresql" {
		return errors.New("scheme must be postgres or postgresql")
	}
	if u.Host == "" {
		return errors.New("host is required")
	}
	if u.User != nil {
		return fmt.Errorf("must not contain credentials; use %s and %s", envDBUser, envDBPassword)
	}
	q := u.Query()
	if q.Has("user") || q.Has("password") {
		return fmt.Errorf("must not contain credentials; use %s and %s", envDBUser, envDBPassword)
	}
	return nil
}
