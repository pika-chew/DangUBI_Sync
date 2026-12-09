//go:build integration

package publicid_test

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
)

// fakeHMAC는 Vault Transit을 대신한다. 키 버전을 바꾸면 같은 입력에도 다른 값을 낸다.
type fakeHMAC struct {
	version atomic.Int32
	calls   atomic.Int32
	err     error
	fixed   []byte // 설정하면 입력과 상관없이 이 값을 낸다(충돌 재현용)
	delay   time.Duration
}

func newFakeHMAC() *fakeHMAC {
	f := &fakeHMAC{}
	f.version.Store(1)
	return f
}

func (f *fakeHMAC) HMAC(_ context.Context, input []byte) (int, []byte, error) {
	f.calls.Add(1)
	time.Sleep(f.delay)
	if f.err != nil {
		return 0, nil, f.err
	}
	v := int(f.version.Load())
	if f.fixed != nil {
		return v, f.fixed, nil
	}
	m := hmac.New(sha256.New, []byte{byte(v)})
	m.Write(input)
	return v, m.Sum(nil), nil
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

func TestIssue_처음이면_Vault로_만들어_키_버전과_함께_저장한다(t *testing.T) {
	pool := newPool(t)
	h := newFakeHMAC()
	s := publicid.NewService(h)
	ctx := context.Background()

	id, err := s.Issue(ctx, pool, "VIN-PSEUDO-0042")
	if err != nil {
		t.Fatalf("Issue: %v", err)
	}
	if len(id.Value) != 43 || id.KeyVersion != 1 {
		t.Errorf("id = %+v, want 43 chars and key version 1", id)
	}

	var stored string
	var version int
	var createdAt time.Time
	if err := pool.QueryRow(ctx,
		"SELECT public_id, key_version, created_at FROM vehicle_public_id WHERE vehicle_id = $1", "VIN-PSEUDO-0042",
	).Scan(&stored, &version, &createdAt); err != nil {
		t.Fatal(err)
	}
	if stored != id.Value || version != 1 {
		t.Errorf("stored = %s v%d, returned %+v", stored, version, id)
	}
	if d := time.Since(createdAt); d < -time.Minute || d > time.Minute {
		t.Errorf("created_at %s is not current UTC", createdAt)
	}
}

func TestIssue_이미_저장된_값은_Vault를_부르지_않고_재사용한다(t *testing.T) {
	pool := newPool(t)
	h := newFakeHMAC()
	s := publicid.NewService(h)
	ctx := context.Background()

	first, err := s.Issue(ctx, pool, "VIN-1")
	if err != nil {
		t.Fatal(err)
	}
	second, err := s.Issue(ctx, pool, "VIN-1")
	if err != nil {
		t.Fatal(err)
	}
	if first != second {
		t.Errorf("first %+v != second %+v", first, second)
	}
	if got := h.calls.Load(); got != 1 {
		t.Errorf("vault calls = %d, want 1", got)
	}
}

func TestIssue_키를_교체해도_기존_차량은_예전_값을_쓰고_새_차량만_새_버전으로_만든다(t *testing.T) {
	pool := newPool(t)
	h := newFakeHMAC()
	s := publicid.NewService(h)
	ctx := context.Background()

	before, err := s.Issue(ctx, pool, "VIN-OLD")
	if err != nil {
		t.Fatal(err)
	}
	h.version.Store(2) // Vault에서 transit 키를 rotate한 상황

	after, err := s.Issue(ctx, pool, "VIN-OLD")
	if err != nil {
		t.Fatal(err)
	}
	if after != before || after.KeyVersion != 1 {
		t.Errorf("existing vehicle changed: before %+v, after %+v", before, after)
	}

	fresh, err := s.Issue(ctx, pool, "VIN-NEW")
	if err != nil {
		t.Fatal(err)
	}
	if fresh.KeyVersion != 2 {
		t.Errorf("new vehicle key version = %d, want 2", fresh.KeyVersion)
	}
}

func TestIssue_같은_차량을_동시에_요청해도_한_값만_저장되고_모두_그_값을_받는다(t *testing.T) {
	pool := newPool(t)
	h := newFakeHMAC()
	h.delay = 20 * time.Millisecond // 모두 Find에서 "없음"을 보고 Vault로 가게 한다
	s := publicid.NewService(h)
	ctx := context.Background()

	const n = 8
	results := make([]publicid.PublicID, n)
	errs := make([]error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			// 중간에 키를 바꿔 서로 다른 후보 값이 경쟁하게 한다.
			if i == n/2 {
				h.version.Store(2)
			}
			results[i], errs[i] = s.Issue(ctx, pool, "VIN-RACE")
		}(i)
	}
	wg.Wait()

	for i := 0; i < n; i++ {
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

func TestIssue_Vault_오류면_아무것도_저장하지_않고_오류를_돌려준다(t *testing.T) {
	pool := newPool(t)
	h := newFakeHMAC()
	h.err = errors.New("vault unavailable")
	s := publicid.NewService(h)

	if _, err := s.Issue(context.Background(), pool, "VIN-1"); err == nil {
		t.Fatal("expected error")
	}
	if got := countRows(t, pool); got != 0 {
		t.Errorf("rows = %d, want 0", got)
	}
}

func TestIssue_다른_차량과_공개ID가_겹치면_저장하지_않고_ErrCollision을_돌려준다(t *testing.T) {
	pool := newPool(t)
	h := newFakeHMAC()
	h.fixed = make([]byte, 32)
	s := publicid.NewService(h)
	ctx := context.Background()

	if _, err := s.Issue(ctx, pool, "VIN-A"); err != nil {
		t.Fatal(err)
	}
	_, err := s.Issue(ctx, pool, "VIN-B")
	if !errors.Is(err, publicid.ErrCollision) {
		t.Fatalf("err = %v, want ErrCollision", err)
	}
	if got := countRows(t, pool); got != 1 {
		t.Errorf("rows = %d, want 1", got)
	}
}

func TestIssue_트랜잭션_안에서도_쓸_수_있다(t *testing.T) {
	pool := newPool(t)
	s := publicid.NewService(newFakeHMAC())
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
