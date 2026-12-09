// Command sync는 프라이빗 PostgreSQL과 AWS 사이를 잇는 DangUBI Sync 서비스다.
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"syscall"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"golang.org/x/sync/errgroup"

	"github.com/pika-chew/DangUBI_Sync/internal/awsclient"
	"github.com/pika-chew/DangUBI_Sync/internal/config"
	"github.com/pika-chew/DangUBI_Sync/internal/health"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vault"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	if err := run(ctx, os.Getenv, os.Stderr); err != nil {
		fmt.Fprintf(os.Stderr, "dangubi-sync: %v\n", err)
		os.Exit(1)
	}
}

// run은 ctx가 끝날 때까지 서비스를 실행하고, 정상 종료하면 nil을 돌려준다.
func run(ctx context.Context, getenv func(string) string, logOut io.Writer) error {
	cfg, err := config.Load(getenv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}

	logger := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: cfg.LogLevel}))

	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)

	// 풀은 접속하지 않고 만들어진다. DB가 내려가 있어도 프로세스는 떠 있고 /readyz만 실패한다.
	pool, err := postgres.NewPool(ctx, cfg.DB)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()

	// Vault에도 이 시점에는 접속하지 않는다. CA 파일 같은 설정 오류만 시작할 때 잡는다.
	// Vault는 차량 연결 때만 쓰므로 /readyz에 넣지 않는다. Vault가 내려가도 outbox 발행은 계속된다.
	vaultClient, err := vault.New(cfg.Vault)
	if err != nil {
		return fmt.Errorf("vault: %w", err)
	}
	linker := vehiclelink.NewLinker(publicid.NewService(vaultClient), cfg.MaxVehiclesPerUser)

	consumer := userevent.NewConsumer(
		awsclient.SQS(cfg.AWS), cfg.UserEventsQueueURL,
		userevent.NewProcessor(pool, linker), logger.With("component", "user-events"), reg)

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.HTTPAddr, err)
	}
	logger.Info("health server started", "addr", ln.Addr().String())

	srv := health.NewServer(reg, map[string]health.Check{
		"postgres": pool.Ping,
	})

	// 헬스 서버와 컨슈머는 함께 돌고, 종료 신호나 한쪽의 오류로 함께 멈춘다.
	// 컨슈머는 받은 메시지를 마저 처리한 뒤 돌아오고, 그다음 DB 풀을 닫는다.
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		if err := srv.Serve(gctx, ln, cfg.ShutdownTimeout); err != nil {
			return fmt.Errorf("health server: %w", err)
		}
		return nil
	})
	g.Go(func() error {
		logger.Info("user event consumer started")
		return consumer.Run(gctx)
	})
	if err := g.Wait(); err != nil {
		return err
	}

	logger.Info("shutdown complete")
	return nil
}
