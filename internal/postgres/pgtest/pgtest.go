// Package pgtest는 PostgreSQL 통합 테스트용 도우미다.
//
// SYNC_TEST_DATABASE_URL이 가리키는 PostgreSQL에 테스트마다 새 데이터베이스를 만들고,
// CronJob 스키마 사본(schema.sql)을 적용한 뒤 테스트가 끝나면 지운다. 테스트끼리 데이터를 공유하지 않는다.
//
// 로컬: scripts/test-integration.sh가 PostgreSQL 컨테이너를 띄우고 이 값을 채운다.
// CI: Jenkinsfile의 Integration Test 단계가 PostgreSQL 컨테이너를 띄우고 이 값을 채운다.
package pgtest

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"net/url"
	"os"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/pika-chew/DangUBI_Sync/internal/config"
)

// EnvAdminURL은 데이터베이스를 만들 권한이 있는 계정의 접속 주소다. 테스트 전용이다.
const EnvAdminURL = "SYNC_TEST_DATABASE_URL"

//go:embed schema.sql
var schemaSQL string

// NewDB는 스키마를 적용한 빈 데이터베이스를 만들고, 그 데이터베이스의 접속 설정을 돌려준다.
// SYNC_TEST_DATABASE_URL이 없으면 테스트를 실패시킨다(조용히 건너뛰지 않는다).
func NewDB(t testing.TB) config.DB {
	t.Helper()

	adminURL := os.Getenv(EnvAdminURL)
	if adminURL == "" {
		t.Fatalf("%s is not set; run scripts/test-integration.sh", EnvAdminURL)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	admin, err := pgx.Connect(ctx, adminURL)
	if err != nil {
		t.Fatalf("connect admin: %v", err)
	}
	defer admin.Close(ctx)

	name := "sync_test_" + randomSuffix(t)
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("create database: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		conn, err := pgx.Connect(ctx, adminURL)
		if err != nil {
			t.Errorf("cleanup connect: %v", err)
			return
		}
		defer conn.Close(ctx)
		if _, err := conn.Exec(ctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("drop database: %v", err)
		}
	})

	db := dbConfig(t, adminURL, name)

	connCfg, err := pgx.ParseConfig(db.URL)
	if err != nil {
		t.Fatalf("parse test url: %v", err)
	}
	connCfg.User = db.User
	connCfg.Password = db.Password.Reveal()
	conn, err := pgx.ConnectConfig(ctx, connCfg)
	if err != nil {
		t.Fatalf("connect test database: %v", err)
	}
	defer conn.Close(ctx)
	// 인자 없는 Exec는 simple protocol이라 여러 문장을 한 번에 실행한다.
	if _, err := conn.Exec(ctx, schemaSQL); err != nil {
		t.Fatalf("apply schema: %v", err)
	}
	return db
}

// dbConfig는 관리자 주소에서 계정 정보를 떼어 내고 데이터베이스 이름을 바꾼다.
// 운영과 같이 URL에는 계정 정보가 없고 계정은 따로 넘기는 형태로 만든다.
func dbConfig(t testing.TB, adminURL, dbName string) config.DB {
	t.Helper()
	u, err := url.Parse(adminURL)
	if err != nil {
		t.Fatalf("parse %s: %v", EnvAdminURL, err)
	}
	user := u.User.Username()
	password, _ := u.User.Password()
	u.User = nil
	u.Path = "/" + dbName
	return config.DB{
		URL:      u.String(),
		User:     user,
		Password: config.Secret(password),
		MaxConns: 4,
	}
}

func randomSuffix(t testing.TB) string {
	t.Helper()
	b := make([]byte, 6)
	if _, err := rand.Read(b); err != nil {
		t.Fatalf("random: %v", err)
	}
	return hex.EncodeToString(b)
}
