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

	"github.com/pika-chew/DangUBI_Sync/internal/config"
	"github.com/pika-chew/DangUBI_Sync/internal/health"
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

	ln, err := net.Listen("tcp", cfg.HTTPAddr)
	if err != nil {
		return fmt.Errorf("listen %s: %w", cfg.HTTPAddr, err)
	}
	logger.Info("health server started", "addr", ln.Addr().String())

	srv := health.NewServer(reg, nil)
	if err := srv.Serve(ctx, ln, cfg.ShutdownTimeout); err != nil {
		return fmt.Errorf("health server: %w", err)
	}

	logger.Info("shutdown complete")
	return nil
}
