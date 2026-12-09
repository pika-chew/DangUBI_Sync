// Package reconcile은 Cognito 사용자 목록과 app_user를 주기적으로 대조해 어긋난 수를 보고한다.
//
// 보고만 하고 고치지 않는다. 가입 이벤트가 유실된 사용자는 다음 차량 연결 요청 때 자동으로 만들어지고,
// 탈퇴 기능이 없어 Cognito에서 사라진 사용자의 삭제 정책은 정하지 않았다.
// Cognito에서는 sub만 받는다(AttributesToGet=sub). 이메일 등 다른 속성은 요청하지 않으며 Username은 기록하지 않는다.
package reconcile

import (
	"context"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	cip "github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider/types"
	"github.com/jackc/pgx/v5"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	runTimeout = 5 * time.Minute
	// gracePeriod보다 최근에 만든 Cognito 사용자는 가입 이벤트가 아직 도착하지 않았을 수 있어 대조에서 뺀다.
	gracePeriod = 15 * time.Minute
	// logSample은 어긋난 sub를 로그에 남기는 최대 개수다.
	logSample = 20
)

// CognitoAPI는 *cognitoidentityprovider.Client가 만족한다.
type CognitoAPI interface {
	ListUsers(ctx context.Context, in *cip.ListUsersInput, opts ...func(*cip.Options)) (*cip.ListUsersOutput, error)
}

// Querier는 *pgxpool.Pool이 만족한다.
type Querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// Result는 한 번 대조한 결과다.
type Result struct {
	CognitoUsers int
	AppUsers     int
	// MissingInDB는 Cognito에는 있지만 app_user에 없는 sub다(가입 이벤트 유실 의심).
	MissingInDB []string
	// MissingInCognito는 app_user에는 있지만 Cognito에 없는 sub다(Cognito에서 삭제됨).
	MissingInCognito []string
}

// Reconciler는 Cognito와 app_user를 대조한다.
type Reconciler struct {
	api      CognitoAPI
	poolID   string
	db       Querier
	interval time.Duration
	logger   *slog.Logger
	now      func() time.Time

	missingInDB, missingInCognito, lastSuccess prometheus.Gauge
	errors                                     prometheus.Counter
}

// New는 Reconciler를 만들고 메트릭을 reg에 등록한다.
func New(api CognitoAPI, userPoolID string, db Querier, interval time.Duration, logger *slog.Logger, reg prometheus.Registerer) *Reconciler {
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
		reg.MustRegister(g)
		return g
	}
	r := &Reconciler{
		api: api, poolID: userPoolID, db: db, interval: interval, logger: logger,
		now:              func() time.Time { return time.Now().UTC() },
		missingInDB:      gauge("dangubi_sync_reconcile_missing_in_db_users", "Cognito users without an app_user row."),
		missingInCognito: gauge("dangubi_sync_reconcile_missing_in_cognito_users", "app_user rows whose sub is not in Cognito."),
		lastSuccess:      gauge("dangubi_sync_reconcile_last_success_timestamp_seconds", "Unix time of the last successful reconciliation."),
		errors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dangubi_sync_reconcile_errors_total", Help: "Failed reconciliations.",
		}),
	}
	reg.MustRegister(r.errors)
	return r
}

// Run은 ctx가 끝날 때까지 interval마다 대조한다. 시작하자마자 한 번 한다.
func (r *Reconciler) Run(ctx context.Context) error {
	t := time.NewTicker(r.interval)
	defer t.Stop()
	for {
		if _, err := r.Reconcile(ctx); err != nil && ctx.Err() == nil {
			r.logger.Warn("cognito reconciliation failed", "err", err)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
		}
	}
}

// Reconcile은 한 번 대조하고 결과를 메트릭과 로그로 남긴다.
func (r *Reconciler) Reconcile(ctx context.Context) (Result, error) {
	ctx, cancel := context.WithTimeout(ctx, runTimeout)
	defer cancel()

	res, err := r.compare(ctx)
	if err != nil {
		r.errors.Inc()
		return Result{}, err
	}
	r.missingInDB.Set(float64(len(res.MissingInDB)))
	r.missingInCognito.Set(float64(len(res.MissingInCognito)))
	r.lastSuccess.Set(float64(r.now().Unix()))

	attrs := []any{
		"cognito_users", res.CognitoUsers, "app_users", res.AppUsers,
		"missing_in_db", len(res.MissingInDB), "missing_in_cognito", len(res.MissingInCognito),
	}
	if len(res.MissingInDB)+len(res.MissingInCognito) == 0 {
		r.logger.Info("cognito reconciliation ok", attrs...)
	} else {
		attrs = append(attrs,
			"missing_in_db_sample", sample(res.MissingInDB), "missing_in_cognito_sample", sample(res.MissingInCognito))
		r.logger.Warn("cognito reconciliation found differences", attrs...)
	}
	return res, nil
}

func (r *Reconciler) compare(ctx context.Context) (Result, error) {
	cognito, err := r.cognitoSubs(ctx)
	if err != nil {
		return Result{}, err
	}
	db, err := r.appUserSubs(ctx)
	if err != nil {
		return Result{}, err
	}

	res := Result{CognitoUsers: len(cognito.all), AppUsers: len(db)}
	for sub := range cognito.settled {
		if !db[sub] {
			res.MissingInDB = append(res.MissingInDB, sub)
		}
	}
	for sub := range db {
		if !cognito.all[sub] {
			res.MissingInCognito = append(res.MissingInCognito, sub)
		}
	}
	slices.Sort(res.MissingInDB)
	slices.Sort(res.MissingInCognito)
	return res, nil
}

type cognitoUsers struct {
	all     map[string]bool // 모든 사용자
	settled map[string]bool // 가입 확인을 마치고 gracePeriod가 지난 사용자
}

func (r *Reconciler) cognitoSubs(ctx context.Context) (cognitoUsers, error) {
	out := cognitoUsers{all: map[string]bool{}, settled: map[string]bool{}}
	cutoff := r.now().Add(-gracePeriod)
	p := cip.NewListUsersPaginator(r.api, &cip.ListUsersInput{
		UserPoolId:      aws.String(r.poolID),
		AttributesToGet: []string{"sub"},
	})
	for p.HasMorePages() {
		page, err := p.NextPage(ctx)
		if err != nil {
			return cognitoUsers{}, fmt.Errorf("cognito list users: %w", err)
		}
		for _, u := range page.Users {
			sub := subOf(u)
			if sub == "" {
				continue
			}
			out.all[sub] = true
			// 가입 이벤트는 가입 확인 뒤에 나간다. 확인 전 사용자는 app_user에 없는 게 정상이다.
			if u.UserStatus == types.UserStatusTypeUnconfirmed {
				continue
			}
			if u.UserCreateDate != nil && u.UserCreateDate.After(cutoff) {
				continue
			}
			out.settled[sub] = true
		}
	}
	return out, nil
}

func subOf(u types.UserType) string {
	for _, a := range u.Attributes {
		if aws.ToString(a.Name) == "sub" {
			return strings.ToLower(aws.ToString(a.Value))
		}
	}
	return ""
}

func (r *Reconciler) appUserSubs(ctx context.Context) (map[string]bool, error) {
	rows, err := r.db.Query(ctx, `SELECT sub::text FROM app_user`)
	if err != nil {
		return nil, fmt.Errorf("load app_user: %w", err)
	}
	subs, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("load app_user: %w", err)
	}
	out := make(map[string]bool, len(subs))
	for _, s := range subs {
		out[s] = true
	}
	return out, nil
}

func sample(subs []string) []string {
	if len(subs) > logSample {
		return subs[:logSample]
	}
	return subs
}
