package postgres

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/pika-chew/DangUBI_Sync/internal/config"
)

func TestNewPool_DB가_없어도_풀은_만들어지고_Ping만_실패한다(t *testing.T) {
	// 127.0.0.1:1은 열려 있지 않아 접속이 바로 거부된다.
	pool, err := NewPool(context.Background(), config.DB{
		URL:      "postgres://127.0.0.1:1/ubi?sslmode=disable",
		User:     "sync",
		Password: "pw-not-in-error",
		MaxConns: 2,
	})
	if err != nil {
		t.Fatalf("NewPool: %v", err)
	}
	defer pool.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = pool.Ping(ctx)
	if err == nil {
		t.Fatal("Ping succeeded against closed port")
	}
	if strings.Contains(err.Error(), "pw-not-in-error") {
		t.Errorf("ping error leaks password: %v", err)
	}
}

func TestNewPool_URL_형식이_틀리면_원문없이_실패한다(t *testing.T) {
	_, err := NewPool(context.Background(), config.DB{
		URL:      "postgres://%zz-secret",
		User:     "sync",
		Password: "pw",
		MaxConns: 2,
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if strings.Contains(err.Error(), "secret") {
		t.Errorf("error leaks url: %v", err)
	}
}
