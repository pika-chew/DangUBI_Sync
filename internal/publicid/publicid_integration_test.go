//go:build integration

package publicid

import (
	"bytes"
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
)

// repeatReader는 같은 바이트를 계속 낸다(충돌 재현용).
type repeatReader struct{ b byte }

func (r repeatReader) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = r.b
	}
	return len(p), nil
}

func newPool(t *testing.T) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func countRows(t *testing.T, pool *pgxpool.Pool) int {
	t.Helper()
	var n int
	if err := pool.QueryRow(context.Background(), "SELECT count(*) FROM vehicle_public_id").Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestIssue_처음이면_난수로_만들어_key_version_0으로_저장한다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	ctx := context.Background()

	id, err := s.Issue(ctx, pool, "VIN-PSEUDO-0042")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if len(id.Value) != 43 || id.KeyVersion != RandomKeyVersion {
		t.Errorf("id = %+v, want 43 chars and key version 0", id)
	}

	var stored string
	var version int
	var createdAt time.Time
	if err := pool.QueryRow(ctx,
		"SELECT public_id, key_version, created_at FROM vehicle_public_id WHERE vehicle_id = $1", "VIN-PSEUDO-0042",
	).Scan(&stored, &version, &createdAt); err != nil {
		t.Fatal(err)
	}
	if stored != id.Value || version != 0 {
		t.Errorf("stored = %s v%d, returned %+v", stored, version, id)
	}
	if d := time.Since(createdAt); d < -time.Minute || d > time.Minute {
		t.Errorf("created_at %s is not current UTC", createdAt)
	}
}

func TestIssue_이미_저장된_값은_새로_만들지_않고_재사용한다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	ctx := context.Background()

	first, err := s.Issue(ctx, pool, "VIN-1")
	if err != nil {
		t.Fatal(err)
	}
	s.random = errReader{} // 다시 만들려고 하면 실패한다
	second, err := s.Issue(ctx, pool, "VIN-1")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Errorf("first %+v != second %+v", first, second)
	}
}

func TestIssue_차량마다_다른_값을_만든다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	a, err := s.Issue(context.Background(), pool, "VIN-A")
	if err != nil {
		t.Fatal(err)
	}
	b, err := s.Issue(context.Background(), pool, "VIN-B")
	if err != nil {
		t.Fatal(err)
	}
	if a.Value == b.Value {
		t.Errorf("same public id for different vehicles: %s", a.Value)
	}
}

func TestIssue_같은_차량을_동시에_요청해도_한_값만_저장되고_모두_그_값을_받는다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	ctx := context.Background()

	const n = 8
	results := make([]PublicID, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			results[i], errs[i] = s.Issue(ctx, pool, "VIN-RACE")
		}()
	}
	close(start)
	wg.Wait()

	for i := range n {
		if errs[i] != nil {
			t.Fatalf("goroutine %d: %v", i, errs[i])
		}
		if results[i] != results[0] {
			t.Errorf("goroutine %d got %+v, goroutine 0 got %+v", i, results[i], results[0])
		}
	}
	if got := countRows(t, pool); got != 1 {
		t.Errorf("rows = %d, want 1", got)
	}
}

type errReader struct{}

func (errReader) Read([]byte) (int, error) { return 0, errors.New("entropy unavailable") }

func TestIssue_난수를_읽지_못하면_아무것도_저장하지_않고_오류를_돌려준다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	s.random = errReader{}
	if _, err := s.Issue(context.Background(), pool, "VIN-1"); err == nil {
		t.Fatal("expected error")
	}
	if got := countRows(t, pool); got != 0 {
		t.Errorf("rows = %d, want 0", got)
	}
}

func TestIssue_다른_차량과_값이_겹치면_새_난수로_다시_시도한다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	ctx := context.Background()
	s.random = repeatReader{0}
	if _, err := s.Issue(ctx, pool, "VIN-A"); err != nil {
		t.Fatal(err)
	}
	// 첫 32바이트는 VIN-A와 같은 값, 그다음은 다른 값
	s.random = io.MultiReader(bytes.NewReader(make([]byte, randomBytes)), repeatReader{1})
	b, err := s.Issue(ctx, pool, "VIN-B")
	if err != nil {
		t.Fatal(err)
	}
	if a, _, _ := s.Find(ctx, pool, "VIN-A"); a.Value == b.Value {
		t.Errorf("collision stored: %s", b.Value)
	}
}

func TestIssue_계속_겹치면_저장하지_않고_ErrCollision을_돌려준다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	s.random = repeatReader{0}
	ctx := context.Background()

	if _, err := s.Issue(ctx, pool, "VIN-A"); err != nil {
		t.Fatal(err)
	}
	_, err := s.Issue(ctx, pool, "VIN-B")
	if !errors.Is(err, ErrCollision) {
		t.Fatalf("err = %v, want ErrCollision", err)
	}
	if got := countRows(t, pool); got != 1 {
		t.Errorf("rows = %d, want 1", got)
	}
}

func TestIssue_트랜잭션_안에서도_쓸_수_있다(t *testing.T) {
	pool := newPool(t)
	s := NewService()
	ctx := context.Background()

	tx, err := pool.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Issue(ctx, tx, "VIN-TX"); err != nil {
		t.Fatal(err)
	}
	if err := tx.Rollback(ctx); err != nil {
		t.Fatal(err)
	}
	if got := countRows(t, pool); got != 0 {
		t.Errorf("rows after rollback = %d, want 0", got)
	}
}
