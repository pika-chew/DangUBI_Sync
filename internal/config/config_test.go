package config

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"
	"time"
)

// validEnv는 필수값만 채운 환경이다. 테스트마다 필요한 값을 덮어쓴다.
func validEnv(overrides map[string]string) func(string) string {
	m := map[string]string{
		"SYNC_DB_URL":                "postgres://db.example:5432/ubi?sslmode=disable",
		"SYNC_DB_USER":               "sync",
		"SYNC_DB_PASSWORD":           "s3cr3t-pw",
		"VAULT_ADDR":                 "https://vault.example:8200",
		"AWS_REGION":                 "ap-northeast-2",
		"AWS_ACCESS_KEY_ID":          "AKIATEST",
		"AWS_SECRET_ACCESS_KEY":      "aws-secret-xyz",
		"SYNC_USER_EVENTS_QUEUE_URL": "https://sqs.ap-northeast-2.amazonaws.com/123456789012/user-events.fifo",
		"SYNC_DYNAMODB_TABLE":        "dangubi-query",
	}
	for k, v := range overrides {
		m[k] = v
	}
	return func(k string) string { return m[k] }
}

func TestLoad_값이_없으면_기본값을_쓴다(t *testing.T) {
	cfg, err := Load(validEnv(nil))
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
	if cfg.DB.MaxConns != 4 {
		t.Errorf("DB.MaxConns = %d, want 4", cfg.DB.MaxConns)
	}
	if cfg.DB.User != "sync" || cfg.DB.Password.Reveal() != "s3cr3t-pw" {
		t.Errorf("DB credentials not loaded: user=%q", cfg.DB.User)
	}
}

func TestLoad_환경변수로_값을_바꾼다(t *testing.T) {
	cfg, err := Load(validEnv(map[string]string{
		"HTTP_ADDR":         ":9090",
		"SHUTDOWN_TIMEOUT":  "30s",
		"LOG_LEVEL":         "debug",
		"SYNC_DB_MAX_CONNS": "8",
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
	if cfg.DB.MaxConns != 8 {
		t.Errorf("DB.MaxConns = %d", cfg.DB.MaxConns)
	}
}

func TestLoad_잘못된_값은_모두_모아_오류로_돌려준다(t *testing.T) {
	_, err := Load(validEnv(map[string]string{
		"SHUTDOWN_TIMEOUT":  "abc",
		"LOG_LEVEL":         "loud",
		"SYNC_DB_MAX_CONNS": "0",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, key := range []string{"SHUTDOWN_TIMEOUT", "LOG_LEVEL", "SYNC_DB_MAX_CONNS"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not mention %s", err, key)
		}
	}
}

func TestLoad_종료_대기시간은_양수여야_한다(t *testing.T) {
	for _, v := range []string{"0s", "-1s"} {
		if _, err := Load(validEnv(map[string]string{"SHUTDOWN_TIMEOUT": v})); err == nil {
			t.Errorf("SHUTDOWN_TIMEOUT=%s: expected error", v)
		}
	}
}

func TestLoad_DB_필수값이_없으면_시작하지_않는다(t *testing.T) {
	_, err := Load(validEnv(map[string]string{
		"SYNC_DB_URL":      "",
		"SYNC_DB_USER":     "",
		"SYNC_DB_PASSWORD": "",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, key := range []string{"SYNC_DB_URL", "SYNC_DB_USER", "SYNC_DB_PASSWORD"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not mention %s", err, key)
		}
	}
}

func TestLoad_DB_URL에_계정정보가_있으면_거부하고_오류에_원문을_넣지_않는다(t *testing.T) {
	for _, u := range []string{
		"postgres://sync:leaked-pw@db:5432/ubi",
		"postgres://db:5432/ubi?user=sync&password=leaked-pw",
	} {
		_, err := Load(validEnv(map[string]string{"SYNC_DB_URL": u}))
		if err == nil {
			t.Errorf("%s: expected error", u)
			continue
		}
		if strings.Contains(err.Error(), "leaked-pw") {
			t.Errorf("error leaks password: %v", err)
		}
	}
}

func TestLoad_DB_URL은_postgres_형식이어야_한다(t *testing.T) {
	for _, u := range []string{"mysql://db:3306/ubi", "postgres:///ubi", "jdbc:postgresql://db:5432/ubi"} {
		if _, err := Load(validEnv(map[string]string{"SYNC_DB_URL": u})); err == nil {
			t.Errorf("%s: expected error", u)
		}
	}
}

func TestSecret_출력과_로그에_값이_드러나지_않는다(t *testing.T) {
	cfg, err := Load(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}

	var logs bytes.Buffer
	slog.New(slog.NewJSONHandler(&logs, nil)).Info("config", "db", cfg.DB, "password", cfg.DB.Password)
	outputs := []string{
		fmt.Sprintf("%v %+v %#v %s", cfg, cfg, cfg, cfg.DB.Password),
		logs.String(),
	}
	for _, out := range outputs {
		if strings.Contains(out, "s3cr3t-pw") || strings.Contains(out, "aws-secret-xyz") {
			t.Errorf("secret leaked: %s", out)
		}
	}
}

func TestLoad_Vault_기본값은_GitOps_설정과_맞춘다(t *testing.T) {
	cfg, err := Load(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	want := Vault{
		Addr:         "https://vault.example:8200",
		AuthMount:    "kubernetes",
		Role:         "dangubi-sync",
		TokenFile:    "/var/run/secrets/vault/token",
		TransitMount: "transit",
		TransitKey:   "vehicle-public-id",
	}
	if cfg.Vault != want {
		t.Errorf("Vault = %+v, want %+v", cfg.Vault, want)
	}
}

func TestLoad_Vault_설정을_환경변수로_바꾼다(t *testing.T) {
	cfg, err := Load(validEnv(map[string]string{
		"VAULT_CACERT":         "/etc/vault/ca.crt",
		"VAULT_K8S_ROLE":       "other-role",
		"VAULT_K8S_AUTH_MOUNT": "k8s",
		"VAULT_K8S_TOKEN_FILE": "/tmp/token",
		"VAULT_TRANSIT_MOUNT":  "transit2",
		"VAULT_TRANSIT_KEY":    "other-key",
	}))
	if err != nil {
		t.Fatal(err)
	}
	v := cfg.Vault
	if v.CACertFile != "/etc/vault/ca.crt" || v.Role != "other-role" || v.AuthMount != "k8s" ||
		v.TokenFile != "/tmp/token" || v.TransitMount != "transit2" || v.TransitKey != "other-key" {
		t.Errorf("Vault = %+v", v)
	}
}

func TestLoad_Vault_주소는_필수이고_https만_받는다(t *testing.T) {
	for _, addr := range []string{"", "http://vault:8200", "https://", "https://token@vault:8200", "vault:8200"} {
		_, err := Load(validEnv(map[string]string{"VAULT_ADDR": addr}))
		if err == nil || !strings.Contains(err.Error(), "VAULT_ADDR") {
			t.Errorf("VAULT_ADDR=%q: err = %v, want VAULT_ADDR error", addr, err)
		}
		if err != nil && strings.Contains(err.Error(), "token@") {
			t.Errorf("error echoes address: %v", err)
		}
	}
}

func TestLoad_AWS와_큐_설정을_읽는다(t *testing.T) {
	cfg, err := Load(validEnv(map[string]string{
		"AWS_ENDPOINT_URL_SQS":      "http://127.0.0.1:4566",
		"AWS_ENDPOINT_URL_DYNAMODB": "http://127.0.0.1:8000",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.AWS.Region != "ap-northeast-2" || cfg.AWS.AccessKeyID != "AKIATEST" || cfg.AWS.SecretAccessKey.Reveal() != "aws-secret-xyz" {
		t.Errorf("AWS = %+v", cfg.AWS)
	}
	if cfg.AWS.SQSEndpoint != "http://127.0.0.1:4566" {
		t.Errorf("SQSEndpoint = %q", cfg.AWS.SQSEndpoint)
	}
	if cfg.AWS.DynamoDBEndpoint != "http://127.0.0.1:8000" || cfg.DynamoDBTable != "dangubi-query" {
		t.Errorf("DynamoDB = %q, %q", cfg.AWS.DynamoDBEndpoint, cfg.DynamoDBTable)
	}
	if cfg.UserEventsQueueURL != "https://sqs.ap-northeast-2.amazonaws.com/123456789012/user-events.fifo" {
		t.Errorf("UserEventsQueueURL = %q", cfg.UserEventsQueueURL)
	}
}

func TestLoad_AWS_필수값이_없으면_시작하지_않는다(t *testing.T) {
	_, err := Load(validEnv(map[string]string{
		"AWS_REGION": "", "AWS_ACCESS_KEY_ID": "", "AWS_SECRET_ACCESS_KEY": "", "SYNC_USER_EVENTS_QUEUE_URL": "",
		"SYNC_DYNAMODB_TABLE": "",
	}))
	if err == nil {
		t.Fatal("expected error")
	}
	for _, key := range []string{"AWS_REGION", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "SYNC_USER_EVENTS_QUEUE_URL", "SYNC_DYNAMODB_TABLE"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("error %q does not mention %s", err, key)
		}
	}
}

func TestLoad_큐_주소는_FIFO여야_한다(t *testing.T) {
	_, err := Load(validEnv(map[string]string{
		"SYNC_USER_EVENTS_QUEUE_URL": "https://sqs.ap-northeast-2.amazonaws.com/123456789012/user-events",
	}))
	if err == nil || !strings.Contains(err.Error(), "SYNC_USER_EVENTS_QUEUE_URL") {
		t.Fatalf("err = %v", err)
	}
}

func TestLoad_사용자당_차량_상한은_기본_3이고_바꿀_수_있다(t *testing.T) {
	cfg, err := Load(validEnv(nil))
	if err != nil || cfg.MaxVehiclesPerUser != 3 {
		t.Fatalf("default = %d, %v", cfg.MaxVehiclesPerUser, err)
	}
	cfg, err = Load(validEnv(map[string]string{"SYNC_MAX_VEHICLES_PER_USER": "5"}))
	if err != nil || cfg.MaxVehiclesPerUser != 5 {
		t.Fatalf("override = %d, %v", cfg.MaxVehiclesPerUser, err)
	}
	for _, v := range []string{"0", "-1", "abc"} {
		if _, err := Load(validEnv(map[string]string{"SYNC_MAX_VEHICLES_PER_USER": v})); err == nil {
			t.Errorf("%s: expected error", v)
		}
	}
}

func TestLoad_outbox_확인_주기는_기본_2초이고_바꿀_수_있다(t *testing.T) {
	cfg, err := Load(validEnv(nil))
	if err != nil || cfg.OutboxPollInterval != 2*time.Second {
		t.Fatalf("default = %v, %v", cfg.OutboxPollInterval, err)
	}
	cfg, err = Load(validEnv(map[string]string{"SYNC_OUTBOX_POLL_INTERVAL": "500ms"}))
	if err != nil || cfg.OutboxPollInterval != 500*time.Millisecond {
		t.Fatalf("custom = %v, %v", cfg.OutboxPollInterval, err)
	}
	for _, v := range []string{"abc", "10ms", "-1s"} {
		if _, err := Load(validEnv(map[string]string{"SYNC_OUTBOX_POLL_INTERVAL": v})); err == nil || !strings.Contains(err.Error(), "SYNC_OUTBOX_POLL_INTERVAL") {
			t.Errorf("%q: err = %v", v, err)
		}
	}
}

func TestLoad_운영_지표와_heartbeat_설정(t *testing.T) {
	cfg, err := Load(validEnv(nil))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StatsInterval != 30*time.Second || cfg.HeartbeatInterval != time.Minute || cfg.CloudWatchNamespace != "" {
		t.Errorf("defaults = %v %v %q", cfg.StatsInterval, cfg.HeartbeatInterval, cfg.CloudWatchNamespace)
	}
	cfg, err = Load(validEnv(map[string]string{
		"SYNC_STATS_INTERVAL": "15s", "SYNC_HEARTBEAT_INTERVAL": "2m", "SYNC_CLOUDWATCH_NAMESPACE": "DangUBI/Sync",
		"AWS_ENDPOINT_URL_CLOUDWATCH": "http://127.0.0.1:4566",
	}))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.StatsInterval != 15*time.Second || cfg.HeartbeatInterval != 2*time.Minute ||
		cfg.CloudWatchNamespace != "DangUBI/Sync" || cfg.AWS.CloudWatchEndpoint != "http://127.0.0.1:4566" {
		t.Errorf("custom = %+v", cfg)
	}
	_, err = Load(validEnv(map[string]string{"SYNC_STATS_INTERVAL": "10ms", "SYNC_HEARTBEAT_INTERVAL": "1s"}))
	for _, key := range []string{"SYNC_STATS_INTERVAL", "SYNC_HEARTBEAT_INTERVAL"} {
		if err == nil || !strings.Contains(err.Error(), key) {
			t.Errorf("err = %v, want %s", err, key)
		}
	}
}

func TestLoad_Cognito_대조_설정(t *testing.T) {
	cfg, err := Load(validEnv(nil))
	if err != nil || cfg.CognitoUserPoolID != "" || cfg.ReconcileInterval != time.Hour {
		t.Fatalf("defaults = %q %v %v", cfg.CognitoUserPoolID, cfg.ReconcileInterval, err)
	}
	cfg, err = Load(validEnv(map[string]string{
		"SYNC_COGNITO_USER_POOL_ID": "ap-northeast-2_abc", "SYNC_COGNITO_RECONCILE_INTERVAL": "30m",
	}))
	if err != nil || cfg.CognitoUserPoolID != "ap-northeast-2_abc" || cfg.ReconcileInterval != 30*time.Minute {
		t.Fatalf("custom = %q %v %v", cfg.CognitoUserPoolID, cfg.ReconcileInterval, err)
	}
	if _, err := Load(validEnv(map[string]string{"SYNC_COGNITO_RECONCILE_INTERVAL": "5s"})); err == nil ||
		!strings.Contains(err.Error(), "SYNC_COGNITO_RECONCILE_INTERVAL") {
		t.Errorf("err = %v", err)
	}
}
