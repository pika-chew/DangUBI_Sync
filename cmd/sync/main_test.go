package main

import (
	"bytes"
	"context"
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

func TestRun_종료_신호를_받으면_정상_종료한다(t *testing.T) {
	env := map[string]string{"HTTP_ADDR": "127.0.0.1:0"}
	logs := &syncBuffer{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- run(ctx, func(k string) string { return env[k] }, logs) }()

	deadline := time.Now().Add(3 * time.Second)
	for !strings.Contains(logs.String(), "health server started") {
		if time.Now().After(deadline) {
			t.Fatalf("server did not start, logs:\n%s", logs)
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("run returned %v, want nil", err)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("run did not return after cancel")
	}
	if !strings.Contains(logs.String(), "shutdown complete") {
		t.Errorf("missing shutdown log:\n%s", logs)
	}
}

func TestRun_설정이_잘못되면_시작하지_않는다(t *testing.T) {
	env := map[string]string{"SHUTDOWN_TIMEOUT": "abc"}
	err := run(context.Background(), func(k string) string { return env[k] }, &bytes.Buffer{})
	if err == nil || !strings.Contains(err.Error(), "load config") {
		t.Fatalf("err = %v, want load config error", err)
	}
}
