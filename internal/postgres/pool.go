// Package postgres는 프라이빗 PostgreSQL 연결 풀을 만든다.
//
// 스키마(DDL)는 DangUBI_CronJob 저장소의 trip-schema-postgresql.sql이 정본이고, GitOps db-init이 적용한다.
// Sync는 테이블을 만들거나 바꾸지 않는다.
package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/config"
)

const (
	connectTimeout    = 5 * time.Second
	healthCheckPeriod = 30 * time.Second
	// DB 시각은 UTC로 저장한다. 세션 시간대를 UTC로 고정해 TIMESTAMP 변환이 서버 설정에 흔들리지 않게 한다.
	sessionTimeZone = "UTC"
	applicationName = "dangubi-sync"
)

// NewPool은 연결 풀을 만든다. 이 시점에는 DB에 접속하지 않으므로 DB가 내려가 있어도 프로세스는 뜬다.
// 접속 가능 여부는 Ping으로 확인하고 /readyz에 반영한다.
func NewPool(ctx context.Context, cfg config.DB) (*pgxpool.Pool, error) {
	pcfg, err := pgxpool.ParseConfig(cfg.URL)
	if err != nil {
		// pgx 파싱 오류에는 접속 문자열이 들어갈 수 있어 원문 오류를 감싸지 않는다.
		return nil, fmt.Errorf("parse database url: invalid format")
	}
	pcfg.ConnConfig.User = cfg.User
	pcfg.ConnConfig.Password = cfg.Password.Reveal()
	pcfg.ConnConfig.ConnectTimeout = connectTimeout
	pcfg.ConnConfig.RuntimeParams["timezone"] = sessionTimeZone
	pcfg.ConnConfig.RuntimeParams["application_name"] = applicationName
	pcfg.MaxConns = cfg.MaxConns
	pcfg.MinConns = 0
	pcfg.HealthCheckPeriod = healthCheckPeriod

	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		return nil, fmt.Errorf("create pool: %w", err)
	}
	return pool, nil
}
