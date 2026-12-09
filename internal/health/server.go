// Package health는 Kubernetes 프로브와 Prometheus 수집용 HTTP 서버를 제공한다.
package health

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"sort"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const readyCheckTimeout = 2 * time.Second

// Check는 준비 상태 확인 함수다. 준비되지 않았으면 오류를 돌려준다.
type Check func(ctx context.Context) error

// Server는 /healthz, /readyz, /metrics를 제공한다.
//   - /healthz: 프로세스가 응답하면 200. 의존 대상은 확인하지 않는다(liveness).
//   - /readyz: 등록된 Check가 모두 통과하면 200, 하나라도 실패하면 503(readiness).
//   - /metrics: gatherer의 메트릭.
type Server struct {
	checks map[string]Check
	mux    *http.ServeMux
}

// NewServer는 서버를 만든다. checks는 이름 → 확인 함수이며 nil이어도 된다.
func NewServer(gatherer prometheus.Gatherer, checks map[string]Check) *Server {
	s := &Server{checks: checks, mux: http.NewServeMux()}
	s.mux.HandleFunc("GET /healthz", s.handleHealthz)
	s.mux.HandleFunc("GET /readyz", s.handleReadyz)
	s.mux.Handle("GET /metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
	return s
}

// Handler는 라우팅된 핸들러를 돌려준다.
func (s *Server) Handler() http.Handler { return s.mux }

// Serve는 ln으로 요청을 받다가 ctx가 끝나면 shutdownTimeout 안에서 정상 종료한다.
func (s *Server) Serve(ctx context.Context, ln net.Listener, shutdownTimeout time.Duration) error {
	srv := &http.Server{
		Handler:           s.mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() { errCh <- srv.Serve(ln) }()

	select {
	case err := <-errCh:
		return err
	case <-ctx.Done():
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		return err
	}
	if err := <-errCh; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

func (s *Server) handleHealthz(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/plain; charset=utf-8")
	_, _ = w.Write([]byte("ok\n"))
}

type readyResponse struct {
	Status string            `json:"status"`
	Checks map[string]string `json:"checks,omitempty"`
}

func (s *Server) handleReadyz(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), readyCheckTimeout)
	defer cancel()

	names := make([]string, 0, len(s.checks))
	for name := range s.checks {
		names = append(names, name)
	}
	sort.Strings(names)

	resp := readyResponse{Status: "ok"}
	code := http.StatusOK
	if len(names) > 0 {
		resp.Checks = make(map[string]string, len(names))
	}
	for _, name := range names {
		if err := s.checks[name](ctx); err != nil {
			// 오류 본문에는 접속 정보가 섞일 수 있으므로 응답에 넣지 않는다.
			resp.Checks[name] = "fail"
			resp.Status = "fail"
			code = http.StatusServiceUnavailable
			continue
		}
		resp.Checks[name] = "ok"
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(resp)
}
