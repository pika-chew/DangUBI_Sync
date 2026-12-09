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

	"github.com/pika-chew/DangUBI_Sync/internal/admin"
	"github.com/pika-chew/DangUBI_Sync/internal/awsclient"
	"github.com/pika-chew/DangUBI_Sync/internal/config"
	"github.com/pika-chew/DangUBI_Sync/internal/health"
	"github.com/pika-chew/DangUBI_Sync/internal/outbox"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/publish"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
	"github.com/pika-chew/DangUBI_Sync/internal/reconcile"
	"github.com/pika-chew/DangUBI_Sync/internal/stats"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vault"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var err error
	if len(os.Args) > 1 && os.Args[1] == "admin" {
		err = runAdmin(ctx, os.Args[2:], os.Getenv, os.Stdout, os.Stderr)
	} else {
		err = run(ctx, os.Getenv, os.Stderr)
	}
	if err != nil {
		fmt.Fprintf(os.Stderr, "dangubi-sync: %v\n", err)
		os.Exit(1)
	}
}

// runAdmin은 시연 준비용 관리 명령을 실행한다. 헬스 서버와 SQS 컨슈머는 띄우지 않고
// 파드에 주입된 DB 계정과 Vault 로그인만 쓴다. 감사 로그는 logOut(표준 오류)에 JSON으로 남긴다.
func runAdmin(ctx context.Context, args []string, getenv func(string) string, out, logOut io.Writer) error {
	cmd, err := admin.Parse(args)
	if err != nil {
		fmt.Fprint(logOut, admin.Usage)
		return err
	}

	cfg, err := config.Load(getenv)
	if err != nil {
		return fmt.Errorf("load config: %w", err)
	}
	logger := slog.New(slog.NewJSONHandler(logOut, &slog.HandlerOptions{Level: cfg.LogLevel})).
		With("component", "admin", "command", cmd.Name)

	pool, err := postgres.NewPool(ctx, cfg.DB)
	if err != nil {
		return fmt.Errorf("postgres: %w", err)
	}
	defer pool.Close()

	vaultClient, err := vault.New(cfg.Vault)
	if err != nil {
		return fmt.Errorf("vault: %w", err)
	}

	linker := vehiclelink.NewLinker(publicid.NewService(vaultClient), cfg.MaxVehiclesPerUser)
	r := &admin.Runner{
		DB:     pool,
		Linker: linker,
		Events: userevent.NewProcessor(pool, linker),
		Out:    out,
		Logger: logger,
	}
	return r.Run(ctx, cmd)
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

	writer := querymodel.NewWriter(awsclient.DynamoDB(cfg.AWS), cfg.DynamoDBTable)
	relay := outbox.NewRelay(pool, publish.NewHandlers(writer).Map(), cfg.OutboxPollInterval,
		logger.With("component", "outbox-relay"), reg)

	collector := stats.NewCollector(pool, cfg.StatsInterval, logger.With("component", "stats"), reg)
	var heartbeat *stats.Heartbeat
	if cfg.CloudWatchNamespace != "" {
		// 지표가 수집 주기 세 번 넘게 갱신되지 않으면(DB에 닿지 못함) heartbeat를 멈춘다.
		heartbeat = stats.NewHeartbeat(awsclient.CloudWatch(cfg.AWS), cfg.CloudWatchNamespace, collector,
			cfg.HeartbeatInterval, 3*cfg.StatsInterval, logger.With("component", "heartbeat"), reg)
	}

	var reconciler *reconcile.Reconciler
	if cfg.CognitoUserPoolID != "" {
		reconciler = reconcile.New(awsclient.Cognito(cfg.AWS), cfg.CognitoUserPoolID, pool, cfg.ReconcileInterval,
			logger.With("component", "reconcile"), reg)
	}

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.HTTPAddr, err)
	}
	logger.Info("health server started", "addr", ln.Addr().String())

	srv := health.NewServer(reg, map[string]health.Check{
		"postgres": pool.Ping,
	})

	// 헬스 서버, 컨슈머, 릴레이는 함께 돌고, 종료 신호나 하나의 오류로 함께 멈춘다.
	// 컨슈머와 릴레이는 잡은 메시지·행을 마저 처리한 뒤 돌아오고, 그다음 DB 풀을 닫는다.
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
	g.Go(func() error {
		logger.Info("outbox relay started")
		return relay.Run(gctx)
	})
	g.Go(func() error { return collector.Run(gctx) })
	if heartbeat != nil {
		g.Go(func() error {
			logger.Info("cloudwatch heartbeat started", "namespace", cfg.CloudWatchNamespace)
			return heartbeat.Run(gctx)
		})
	} else {
		logger.Info("cloudwatch heartbeat disabled", "reason", "SYNC_CLOUDWATCH_NAMESPACE is empty")
	}
	if reconciler != nil {
		g.Go(func() error {
			logger.Info("cognito reconciliation started")
			return reconciler.Run(gctx)
		})
	} else {
		logger.Info("cognito reconciliation disabled", "reason", "SYNC_COGNITO_USER_POOL_ID is empty")
	}
	if err := g.Wait(); err != nil {
		return err
	}

	logger.Info("shutdown complete")
	return nil
}
