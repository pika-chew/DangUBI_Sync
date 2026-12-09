//go:build integration

package reconcile

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cip "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"

	"github.com/pika-chew/DangUBI_Sync/internal/postgres"
	"github.com/pika-chew/DangUBI_Sync/internal/postgres/pgtest"
)

var now = time.Date(2026, 12, 9, 1, 0, 0, 0, time.UTC)

const (
	subA = "aaaaaaaa-0000-0000-0000-000000000001"
	subB = "aaaaaaaa-0000-0000-0000-000000000002"
	subC = "aaaaaaaa-0000-0000-0000-000000000003"
	subD = "aaaaaaaa-0000-0000-0000-000000000004"
	subE = "aaaaaaaa-0000-0000-0000-000000000005"
	subF = "aaaaaaaa-0000-0000-0000-000000000006"
)

// fakeCognito는 pageSize씩 나눠 돌려준다.
type fakeCognito struct {
	users    []types.UserType
	pageSize int
	inputs   []*cip.ListUsersInput
	err      error
}

func (f *fakeCognito) ListUsers(_ context.Context, in *cip.ListUsersInput, _ ...func(*cip.Options)) (*cip.ListUsersOutput, error) {
	f.inputs = append(f.inputs, in)
	if f.err != nil {
		return nil, f.err
	}
	start := 0
	if in.PaginationToken != nil {
		for i, u := range f.users {
			if subOf(u) == *in.PaginationToken {
				start = i
			}
		}
	}
	end := min(start+f.pageSize, len(f.users))
	out := &cip.ListUsersOutput{Users: f.users[start:end]}
	if end < len(f.users) {
		out.PaginationToken = aws.String(subOf(f.users[end]))
	}
	return out, nil
}

func user(sub string, status types.UserStatusType, created time.Time) types.UserType {
	return types.UserType{
		Attributes:     []types.AttributeType{{Name: aws.String("sub"), Value: aws.String(strings.ToUpper(sub))}},
		UserStatus:     status,
		UserCreateDate: aws.Time(created),
		Username:       aws.String("someone@example.com"),
	}
}

func newPool(t *testing.T, subs ...string) *pgxpool.Pool {
	t.Helper()
	pool, err := postgres.NewPool(context.Background(), pgtest.NewDB(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	for _, s := range subs {
		if _, err := pool.Exec(context.Background(),
			`INSERT INTO app_user (sub, created_at, updated_at) VALUES ($1, $2, $2)`, s, now); err != nil {
			t.Fatal(err)
		}
	}
	return pool
}

func newReconciler(api CognitoAPI, pool *pgxpool.Pool, logs *bytes.Buffer) *Reconciler {
	r := New(api, "pool-id", pool, time.Hour, slog.New(slog.NewJSONHandler(logs, nil)), prometheus.NewRegistry())
	r.now = func() time.Time { return now }
	return r
}

func TestReconcile_어긋난_사용자를_양쪽으로_찾는다(t *testing.T) {
	old := now.Add(-24 * time.Hour)
	api := &fakeCognito{pageSize: 2, users: []types.UserType{
		user(subA, types.UserStatusTypeConfirmed, old),                   // 양쪽에 있음
		user(subB, types.UserStatusTypeConfirmed, old),                   // DB에 없음 → 유실
		user(subC, types.UserStatusTypeUnconfirmed, old),                 // 가입 확인 전 → 대조 제외
		user(subD, types.UserStatusTypeConfirmed, now.Add(-time.Minute)), // 방금 가입 → 대조 제외
		user(subE, types.UserStatusTypeExternalProvider, old),            // DB에 없음 → 유실
	}}
	pool := newPool(t, subA, subF) // subF: Cognito에 없음
	var logs bytes.Buffer
	r := newReconciler(api, pool, &logs)

	res, err := r.Reconcile(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if res.CognitoUsers != 5 || res.AppUsers != 2 {
		t.Errorf("counts = %d / %d", res.CognitoUsers, res.AppUsers)
	}
	if !slices.Equal(res.MissingInDB, []string{subB, subE}) {
		t.Errorf("missing in db = %v", res.MissingInDB)
	}
	if !slices.Equal(res.MissingInCognito, []string{subF}) {
		t.Errorf("missing in cognito = %v", res.MissingInCognito)
	}
	if testutil.ToFloat64(r.missingInDB) != 2 || testutil.ToFloat64(r.missingInCognito) != 1 {
		t.Error("gauges not set")
	}
	if len(api.inputs) != 3 {
		t.Errorf("pages = %d, want 3", len(api.inputs))
	}
	for _, in := range api.inputs {
		if !slices.Equal(in.AttributesToGet, []string{"sub"}) || *in.UserPoolId != "pool-id" {
			t.Errorf("input = %+v", in)
		}
	}
	if strings.Contains(logs.String(), "example.com") {
		t.Errorf("log contains username: %s", logs.String())
	}
	if !strings.Contains(logs.String(), "differences") {
		t.Errorf("missing warn log: %s", logs.String())
	}

	// app_user에 채우면 다시 맞는다. (subF는 Cognito에서 사라진 사용자라 그대로 남는다)
	for _, s := range []string{subB, subE} {
		if _, err := pool.Exec(context.Background(), `INSERT INTO app_user (sub, created_at, updated_at) VALUES ($1, $2, $2)`, s, now); err != nil {
			t.Fatal(err)
		}
	}
	res, err = r.Reconcile(context.Background())
	if err != nil || len(res.MissingInDB) != 0 || len(res.MissingInCognito) != 1 {
		t.Fatalf("after fix = %+v %v", res, err)
	}
}

func TestReconcile_Cognito_오류면_메트릭을_바꾸지_않고_오류를_센다(t *testing.T) {
	pool := newPool(t, subA)
	api := &fakeCognito{pageSize: 10, users: []types.UserType{user(subB, types.UserStatusTypeConfirmed, now.Add(-time.Hour))}}
	r := newReconciler(api, pool, &bytes.Buffer{})
	if _, err := r.Reconcile(context.Background()); err != nil {
		t.Fatal(err)
	}

	api.err = errors.New("access denied")
	if _, err := r.Reconcile(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if testutil.ToFloat64(r.errors) != 1 || testutil.ToFloat64(r.missingInDB) != 1 {
		t.Errorf("errors = %v, missingInDB = %v", testutil.ToFloat64(r.errors), testutil.ToFloat64(r.missingInDB))
	}
}
