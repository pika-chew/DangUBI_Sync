//go:build integration

package admin_test

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/admin"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
	"github.com/pika-chew/DangUBI_Sync/internal/publicid"
	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

const (
	userA = "3f1c9a2e-5b7d-4e8f-a1c2-6d9e0f1a2b3c"
	userB = "8a2d4c6e-1f3b-4a5c-9e7d-0b2f4d6a8c1e"
)

type env struct {
	pool *pgxpool.Pool
	out  *bytes.Buffer
	logs *bytes.Buffer
	r    *admin.Runner
}

func newEnv(t *testing.T, trips map[string]int) *env {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for vin, n := range trips {
		for i := 0; i < n; i++ {
			if _, err := pool.Exec(context.Background(),
				`INSERT INTO trip (vehicle_id, tid, status, created_at, updated_at) VALUES ($1, $2, 'COMPLETED', now(), now())`,
				vin, i+1); err != nil {
				t.Fatal(err)
			}
		}
	}
	e := &env{pool: pool, out: &bytes.Buffer{}, logs: &bytes.Buffer{}}
	linker := vehiclelink.NewLinker(publicid.NewService(), 3)
	e.r = &admin.Runner{
		DB:     pool,
		Linker: linker,
		Events: userevent.NewProcessor(pool, linker),
		Out:    e.out,
		Logger: slog.New(slog.NewJSONHandler(e.logs, nil)),
	}
	return e
}

func (e *env) run(t *testing.T, args ...string) error {
	t.Helper()
	cmd, err := admin.Parse(args)
	if err != nil {
		t.Fatalf("Parse(%v): %v", args, err)
	}
	e.out.Reset()
	return e.r.Run(context.Background(), cmd)
}

func TestCandidates_미연결_차량을_trip이_많은_순으로_보여준다(t *testing.T) {
	e := newEnv(t, map[string]int{"VIN-A": 1, "VIN-B": 4, "VIN-C": 2})
	if err := e.run(t, "link", "--sub", userA, "--vehicle", "VIN-C"); err != nil {
		t.Fatal(err)
	}

	if err := e.run(t, "candidates"); err != nil {
		t.Fatal(err)
	}
	out := e.out.String()
	if strings.Contains(out, "VIN-C") {
		t.Errorf("linked vehicle listed:\n%s", out)
	}
	b, a := strings.Index(out, "VIN-B"), strings.Index(out, "VIN-A")
	if b < 0 || a < 0 || b > a {
		t.Errorf("want VIN-B (4 trips) before VIN-A (1 trip):\n%s", out)
	}
	if !strings.Contains(out, "2 vehicle(s) shown") {
		t.Errorf("missing count:\n%s", out)
	}
}

func TestCandidates_limit만큼만_보여준다(t *testing.T) {
	e := newEnv(t, map[string]int{"VIN-A": 1, "VIN-B": 2, "VIN-C": 3})
	if err := e.run(t, "candidates", "--limit", "1"); err != nil {
		t.Fatal(err)
	}
	if out := e.out.String(); !strings.Contains(out, "VIN-C") || strings.Contains(out, "VIN-B") {
		t.Errorf("limit 1 output:\n%s", out)
	}
}

func TestLink_지정한_차량을_연결하고_outbox와_감사_로그를_남긴다(t *testing.T) {
	e := newEnv(t, map[string]int{"VIN-A": 9, "VIN-B": 1})

	if err := e.run(t, "link", "--sub", userA, "--vehicle", "VIN-B"); err != nil {
		t.Fatalf("link: %v", err)
	}
	if !strings.Contains(e.out.String(), "linked: sub="+userA+" vehicle=VIN-B") {
		t.Errorf("output:\n%s", e.out.String())
	}
	if !strings.Contains(e.logs.String(), `"msg":"admin link committed"`) {
		t.Errorf("audit log missing:\n%s", e.logs.String())
	}
	var n int
	if err := e.pool.QueryRow(context.Background(),
		`SELECT count(*) FROM outbox WHERE event_type = 'VEHICLE_LINKED' AND status = 'PENDING'`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Errorf("pending VEHICLE_LINKED = %d, want 1", n)
	}
	if e.count(t, `SELECT count(*) FROM vehicle_link WHERE vehicle_id = 'VIN-B' AND vehicle_model IS NULL AND plate_number IS NULL`) != 1 {
		t.Error("admin link metadata should be NULL")
	}

	if err := e.run(t, "links", "--sub", userA); err != nil {
		t.Fatal(err)
	}
	if out := e.out.String(); !strings.Contains(out, "VIN-B") || !strings.Contains(out, "1 vehicle(s) linked") {
		t.Errorf("links output:\n%s", out)
	}
}

func TestLink_규칙에_걸리면_오류이고_아무것도_남기지_않는다(t *testing.T) {
	e := newEnv(t, map[string]int{"VIN-A": 1, "VIN-B": 1, "VIN-C": 1, "VIN-D": 1})
	if err := e.run(t, "link", "--sub", userA, "--vehicle", "VIN-A"); err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		args   []string
		reason string
	}{
		{[]string{"link", "--sub", userB, "--vehicle", "VIN-A"}, "VEHICLE_ALREADY_LINKED"},
		{[]string{"link", "--sub", userB, "--vehicle", "VIN-NONE"}, "VEHICLE_NOT_FOUND"},
	}
	for _, c := range cases {
		err := e.run(t, c.args...)
		if err == nil || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%v: err = %v, want %s", c.args, err, c.reason)
		}
	}

	for _, v := range []string{"VIN-B", "VIN-C"} {
		if err := e.run(t, "link", "--sub", userA, "--vehicle", v); err != nil {
			t.Fatal(err)
		}
	}
	if err := e.run(t, "link", "--sub", userA, "--vehicle", "VIN-D"); err == nil || !strings.Contains(err.Error(), "VEHICLE_LIMIT_EXCEEDED") {
		t.Errorf("4th link err = %v, want VEHICLE_LIMIT_EXCEEDED", err)
	}

	var links, outbox int
	if err := e.pool.QueryRow(context.Background(),
		`SELECT (SELECT count(*) FROM vehicle_link), (SELECT count(*) FROM outbox)`).Scan(&links, &outbox); err != nil {
		t.Fatal(err)
	}
	if links != 3 || outbox != 3 {
		t.Errorf("links = %d, outbox = %d, want 3 each", links, outbox)
	}
	if !strings.Contains(e.logs.String(), `"msg":"admin link refused"`) {
		t.Errorf("refusal not logged:\n%s", e.logs.String())
	}
}

func TestLinks_연결이_없으면_빈_목록이다(t *testing.T) {
	e := newEnv(t, nil)
	if err := e.run(t, "links", "--sub", userB); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(e.out.String(), "0 vehicle(s) linked") {
		t.Errorf("output:\n%s", e.out.String())
	}
}

func (e *env) count(t *testing.T, sql string, args ...any) int {
	t.Helper()
	var n int
	if err := e.pool.QueryRow(context.Background(), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func TestSignup_SQS와_같은_처리기로_사용자를_만들고_inbox에_남긴다(t *testing.T) {
	e := newEnv(t, nil)
	if err := e.run(t, "signup", "--sub", userA); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(e.out.String(), "USER_CREATED: sub="+userA) || !strings.Contains(e.out.String(), "outcome=processed") {
		t.Errorf("output:\n%s", e.out.String())
	}
	if e.count(t, `SELECT count(*) FROM app_user WHERE sub = $1`, userA) != 1 {
		t.Error("app_user missing")
	}
	if e.count(t, `SELECT count(*) FROM user_event_inbox WHERE sub = $1 AND event_type = 'USER_CREATED' AND event_id LIKE 'admin-%'`, userA) != 1 {
		t.Error("inbox row missing")
	}
	// 같은 사용자를 다시 만들어도 오류가 아니다(이벤트 id가 새로 생기므로 inbox에는 하나 더 남는다).
	if err := e.run(t, "signup", "--sub", userA); err != nil {
		t.Fatalf("second signup: %v", err)
	}
}

func TestSignup_sub를_비우면_새로_만든다(t *testing.T) {
	e := newEnv(t, nil)
	if err := e.run(t, "signup"); err != nil {
		t.Fatal(err)
	}
	if e.count(t, `SELECT count(*) FROM app_user`) != 1 {
		t.Errorf("output:\n%s", e.out.String())
	}
}

func TestRequestLink_자동_배정으로_연결하고_outbox를_남긴다(t *testing.T) {
	e := newEnv(t, map[string]int{"VIN-A": 1, "VIN-B": 5})
	if err := e.run(t, "signup", "--sub", userA); err != nil {
		t.Fatal(err)
	}
	if err := e.run(t, "request-link", "--sub", userA); err != nil {
		t.Fatal(err)
	}
	out := e.out.String()
	if !strings.Contains(out, "outcome=processed") || !strings.Contains(out, "VIN-B") || !strings.Contains(out, "1 vehicle(s) linked") {
		t.Errorf("output:\n%s", out)
	}
	if e.count(t, `SELECT count(*) FROM outbox WHERE event_type = 'VEHICLE_LINKED' AND status = 'PENDING'`) != 1 {
		t.Error("outbox row missing")
	}
	if e.count(t, `SELECT count(*) FROM vehicle_link WHERE vehicle_id = 'VIN-B' AND vehicle_model IS NULL AND plate_number IS NULL`) != 1 {
		t.Error("admin request-link metadata should be NULL")
	}
	if !strings.Contains(e.logs.String(), `"msg":"admin user event processed"`) {
		t.Errorf("audit log missing:\n%s", e.logs.String())
	}
}

func TestRequestLink_남은_차량이_없으면_사유와_함께_오류다(t *testing.T) {
	e := newEnv(t, nil)
	err := e.run(t, "request-link", "--sub", userA)
	if err == nil || !strings.Contains(err.Error(), "NO_AVAILABLE_VEHICLE") {
		t.Fatalf("err = %v", err)
	}
	if e.count(t, `SELECT count(*) FROM user_event_inbox WHERE result = 'LINK_FAILED'`) != 1 {
		t.Error("LINK_FAILED inbox row missing")
	}
}
