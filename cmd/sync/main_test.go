package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

// syncBuffer는 run의 고루틴과 테스트가 함께 쓰는 로그 버퍼다.
type syncBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}

// unreachableDBEnv는 닫힌 포트를 가리키는 DB 설정이다. 풀은 만들어지지만 Ping은 실패한다.
func unreachableDBEnv() map[string]string {
	return map[string]string{
		"HTTP_ADDR":        "127.0.0.1:0",
		"SYNC_DB_URL":      "postgres://127.0.0.1:1/ubi?sslmode=disable",
		"SYNC_DB_USER":     "sync",
		"SYNC_DB_PASSWORD": "pw",
		"VAULT_ADDR":       "https://127.0.0.1:1",
		// SQS도 닫힌 포트를 가리켜 실제 AWS에 접속하지 않는다. 수신 실패는 재시도하며 프로세스는 계속 뜬다.
		"AWS_REGION":                 "ap-northeast-2",
		"AWS_ACCESS_KEY_ID":          "AKIATEST",
		"AWS_SECRET_ACCESS_KEY":      "secret",
		"AWS_ENDPOINT_URL_SQS":       "http://127.0.0.1:1",
		"SYNC_USER_EVENTS_QUEUE_URL": "http://127.0.0.1:1/123456789012/user-events.fifo",
		"SYNC_DYNAMODB_TABLE":        "dangubi-query",
		"AWS_ENDPOINT_URL_DYNAMODB":  "http://127.0.0.1:1",
	}
}

// waitForAddr는 "health server started" 로그에서 서버 주소를 꺼낸다.
func waitForAddr(t *testing.T, logs *syncBuffer) string {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for time.Now().Before(deadline) {
		sc := bufio.NewScanner(strings.NewReader(logs.String()))
		for sc.Scan() {
			var line struct {
				Msg  string `json:"msg"`
				Addr string `json:"addr"`
			}
			if json.Unmarshal(sc.Bytes(), &line) == nil && line.Msg == "health server started" {
				return line.Addr
			}
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("server did not start, logs:\n%s", logs)
	return ""
}

func TestRun_DB가_없어도_뜨고_readyz만_실패하며_종료_신호에_정상_종료한다(t *testing.T) {
	env := unreachableDBEnv()
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, func(k string) string { return env[k] }, logs) }()

	addr := waitForAddr(t, logs)
	for path, want := range map[string]int{
		"/healthz": http.StatusOK,
		"/readyz":  http.StatusServiceUnavailable,
	} {
		resp, err := http.Get("http://" + addr + path)
		if err != nil {
			t.Fatalf("GET %s: %v", path, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		resp.Body.Close()
		if resp.StatusCode != want {
			t.Errorf("GET %s = %d, want %d", path, resp.StatusCode, want)
		}
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("run did not return after cancel")
	}
	for _, msg := range []string{"user event consumer started", "outbox relay started"} {
		if !strings.Contains(logs.String(), msg) {
			t.Errorf("missing %q:\n%s", msg, logs)
		}
	}
	if !strings.Contains(logs.String(), "shutdown complete") {
		t.Errorf("missing shutdown log:\n%s", logs)
	}
}

func TestRun_설정이_잘못되면_시작하지_않는다(t *testing.T) {
	env := unreachableDBEnv()
	env["SHUTDOWN_TIMEOUT"] = "abc"
	err := run(context.Background(), func(k string) string { return env[k] }, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "load config") {
		t.Fatalf("err = %v, want load config error", err)
	}
}

func TestRunAdmin_인자가_잘못되면_설정을_읽기_전에_사용법을_보여준다(t *testing.T) {
	var out, logs bytes.Buffer
	// 환경변수가 하나도 없어도 사용법 오류가 먼저 나야 한다.
	err := runAdmin(context.Background(), []string{"link", "--sub", "not-uuid"}, func(string) string { return "" }, &out, &logs)
	if err == nil || strings.Contains(err.Error(), "load config") {
		t.Fatalf("err = %v, want usage error", err)
	}
	if !strings.Contains(logs.String(), "usage:") {
		t.Errorf("usage not shown: %s", logs.String())
	}
}
