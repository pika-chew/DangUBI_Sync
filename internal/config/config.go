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

	// ConfigMap
	envAWSRegion          = "AWS_REGION"
	envSQSEndpoint        = "AWS_ENDPOINT_URL_SQS"
	envDynamoDBEndpoint   = "AWS_ENDPOINT_URL_DYNAMODB"
	envDynamoDBTable      = "SYNC_DYNAMODB_TABLE"
	envUserEventsQueueURL = "SYNC_USER_EVENTS_QUEUE_URL"
	envMaxVehiclesPerUser = "SYNC_MAX_VEHICLES_PER_USER"
	envOutboxPollInterval = "SYNC_OUTBOX_POLL_INTERVAL"
	envStatsInterval      = "SYNC_STATS_INTERVAL"
	envCloudWatchNS       = "SYNC_CLOUDWATCH_NAMESPACE"
	envHeartbeatInterval  = "SYNC_HEARTBEAT_INTERVAL"
	envCloudWatchEndpoint = "AWS_ENDPOINT_URL_CLOUDWATCH"
	envCognitoUserPoolID  = "SYNC_COGNITO_USER_POOL_ID"
	envReconcileInterval  = "SYNC_COGNITO_RECONCILE_INTERVAL"
	// Vault 비밀값 (ubi/sync/aws)
	envAWSAccessKeyID     = "AWS_ACCESS_KEY_ID"
	envAWSSecretAccessKey = "AWS_SECRET_ACCESS_KEY"

	defaultHTTPAddr        = ":8080"
	defaultShutdownTimeout = 10 * time.Second
	defaultDBMaxConns      = 4
	defaultMaxVehicles     = 3
	defaultOutboxPoll      = 2 * time.Second
	defaultStatsInterval   = 30 * time.Second
	defaultHeartbeat       = time.Minute
	defaultReconcile       = time.Hour
)

// Config는 Sync 프로세스 설정이다.
type Config struct {
	// HTTPAddr는 헬스·메트릭 서버 주소다.
	HTTPAddr string
	// ShutdownTimeout은 종료 신호를 받은 뒤 진행 중인 작업을 마칠 때까지 기다리는 최대 시간이다.
	ShutdownTimeout time.Duration
	LogLevel        slog.Level
	DB              DB
	AWS             AWS
	// UserEventsQueueURL은 user-events.fifo 큐 주소다.
	UserEventsQueueURL string
	// DynamoDBTable은 조회 모델(pk·sk) 테이블 이름이다.
	DynamoDBTable string
	// MaxVehiclesPerUser는 사용자당 연결할 수 있는 차량 수 상한이다.
	MaxVehiclesPerUser int
	// OutboxPollInterval은 처리할 outbox 행이 없을 때 다시 확인하기까지 기다리는 시간이다.
	OutboxPollInterval time.Duration
	// StatsInterval은 운영 지표(미발행 행, FAILED 수, 남은 후보 수)를 DB에서 모으는 주기다.
	StatsInterval time.Duration
	// CloudWatchNamespace가 비어 있으면 CloudWatch heartbeat를 보내지 않는다.
	CloudWatchNamespace string
	// HeartbeatInterval은 CloudWatch heartbeat 주기다.
	HeartbeatInterval time.Duration
	// CognitoUserPoolID가 비어 있으면 Cognito 사용자 대조를 하지 않는다.
	CognitoUserPoolID string
	// ReconcileInterval은 Cognito 사용자 대조 주기다.
	ReconcileInterval time.Duration
}

// AWS는 AWS 접속 설정이다. 액세스 키는 GitOps가 Vault ubi/sync/aws에서 주입한다.
// SDK 기본 자격 증명 체인(프로필, IMDS 등)은 쓰지 않고 이 키만 쓴다.
type AWS struct {
	Region          string
	AccessKeyID     string
	SecretAccessKey Secret
	// SQSEndpoint는 SQS 엔드포인트를 바꿀 때만 쓴다(로컬 테스트용). 비어 있으면 리전 기본값이다.
	SQSEndpoint string
	// DynamoDBEndpoint는 DynamoDB 엔드포인트를 바꿀 때만 쓴다(로컬 테스트용). 비어 있으면 리전 기본값이다.
	DynamoDBEndpoint string
	// CloudWatchEndpoint는 CloudWatch 엔드포인트를 바꿀 때만 쓴다(로컬 테스트용). 비어 있으면 리전 기본값이다.
	CloudWatchEndpoint string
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
		HTTPAddr:           defaultHTTPAddr,
		ShutdownTimeout:    defaultShutdownTimeout,
		LogLevel:           slog.LevelInfo,
		DB:                 DB{MaxConns: defaultDBMaxConns},
		MaxVehiclesPerUser: defaultMaxVehicles,
		OutboxPollInterval: defaultOutboxPoll,
		StatsInterval:      defaultStatsInterval,
		HeartbeatInterval:  defaultHeartbeat,
		ReconcileInterval:  defaultReconcile,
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

	if cfg.AWS.Region = get(envAWSRegion); cfg.AWS.Region == "" {
		errs = append(errs, fmt.Errorf("%s: required", envAWSRegion))
	}
	if cfg.AWS.AccessKeyID = get(envAWSAccessKeyID); cfg.AWS.AccessKeyID == "" {
		errs = append(errs, fmt.Errorf("%s: required (Vault secret)", envAWSAccessKeyID))
	}
	if cfg.AWS.SecretAccessKey = Secret(get(envAWSSecretAccessKey)); cfg.AWS.SecretAccessKey == "" {
		errs = append(errs, fmt.Errorf("%s: required (Vault secret)", envAWSSecretAccessKey))
	}
	for env, dst := range map[string]*string{
		envSQSEndpoint:        &cfg.AWS.SQSEndpoint,
		envDynamoDBEndpoint:   &cfg.AWS.DynamoDBEndpoint,
		envCloudWatchEndpoint: &cfg.AWS.CloudWatchEndpoint,
	} {
		if v := get(env); v != "" {
			if u, err := url.Parse(v); err != nil || u.Host == "" || u.User != nil {
				errs = append(errs, fmt.Errorf("%s: must be a URL without credentials", env))
			} else {
				*dst = v
			}
		}
	}
	if cfg.DynamoDBTable = get(envDynamoDBTable); cfg.DynamoDBTable == "" {
		errs = append(errs, fmt.Errorf("%s: required", envDynamoDBTable))
	}
	if v := get(envUserEventsQueueURL); v == "" {
		errs = append(errs, fmt.Errorf("%s: required", envUserEventsQueueURL))
	} else if u, err := url.Parse(v); err != nil || u.Host == "" || !strings.HasSuffix(u.Path, ".fifo") {
		errs = append(errs, fmt.Errorf("%s: must be a FIFO queue URL (ending in .fifo)", envUserEventsQueueURL))
	} else {
		cfg.UserEventsQueueURL = v
	}

	minDuration := func(env string, min time.Duration, dst *time.Duration) {
		v := get(env)
		if v == "" {
			return
		}
		d, err := time.ParseDuration(v)
		switch {
		case err != nil:
			errs = append(errs, fmt.Errorf("%s: %w", env, err))
		case d < min:
			errs = append(errs, fmt.Errorf("%s: must be at least %s, got %s", env, min, v))
		default:
			*dst = d
		}
	}
	minDuration(envOutboxPollInterval, 100*time.Millisecond, &cfg.OutboxPollInterval)
	minDuration(envStatsInterval, time.Second, &cfg.StatsInterval)
	minDuration(envHeartbeatInterval, 10*time.Second, &cfg.HeartbeatInterval)
	minDuration(envReconcileInterval, time.Minute, &cfg.ReconcileInterval)
	cfg.CloudWatchNamespace = get(envCloudWatchNS)
	cfg.CognitoUserPoolID = get(envCognitoUserPoolID)

	if v := get(envMaxVehiclesPerUser); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil || n <= 0 {
			errs = append(errs, fmt.Errorf("%s: must be a positive integer, got %q", envMaxVehiclesPerUser, v))
		} else {
			cfg.MaxVehiclesPerUser = n
		}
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
