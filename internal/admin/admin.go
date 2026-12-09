// Package admin은 시연 준비용 개발자 명령이다. Sync 파드 안에서 kubectl exec로 실행한다.
//
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin candidates
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin links --sub <sub>
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin link --sub <sub> --vehicle <VIN>
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin signup [--sub <sub>]
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin request-link --sub <sub>
//
// signup·request-link는 SQS 없이 사용자 이벤트(USER_CREATED, VEHICLE_LINK_REQUESTED)를 넣는 개발자 테스트용이다.
// SQS 메시지와 같은 형식의 본문을 만들어 컨슈머와 같은 처리기(userevent.Processor)로 처리하므로,
// inbox 기록·자동 배정·outbox 기록까지 SQS로 받은 것과 똑같이 남는다. SQS 수신·삭제 단계만 건너뛴다.
// 연결은 자동 배정과 같은 vehiclelink 경로를 쓴다(상한, 재배정 금지, 공개 ID 발급, outbox 기록).
// 연결은 되돌릴 수 없으므로 link는 대상과 결과를 감사 로그로 남긴다.
// 가명 VIN은 프라이빗 쪽 정보라 이 명령의 출력에는 나오지만, AWS로 나가는 데이터에는 들어가지 않는다.
package admin

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"regexp"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/pika-chew/DangUBI_Sync/internal/userevent"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

const defaultCandidateLimit = 50

// Usage는 admin 명령 사용법이다.
const Usage = `usage:
  dangubi-sync admin candidates [--limit N]           연결되지 않은 차량과 trip 수 (trip이 많은 순)
  dangubi-sync admin links --sub <sub>                사용자에게 연결된 차량
  dangubi-sync admin link --sub <sub> --vehicle <VIN> 지정한 차량을 사용자에게 연결 (되돌릴 수 없음)
  dangubi-sync admin signup [--sub <sub>]             [테스트] SQS 없이 USER_CREATED 처리 (sub를 비우면 새로 만듦)
  dangubi-sync admin request-link --sub <sub>         [테스트] SQS 없이 VEHICLE_LINK_REQUESTED 처리 (자동 배정)
`

// ErrUsage는 명령 인자가 잘못된 경우다.
var ErrUsage = errors.New("invalid admin command")

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Command는 해석한 admin 명령이다.
type Command struct {
	Name      string // candidates, links, link, signup, request-link
	Sub       string
	VehicleID string
	Limit     int
}

// Parse는 "admin" 뒤의 인자를 해석한다. DB나 설정 없이 검사할 수 있는 오류는 여기서 잡는다.
func Parse(args []string) (Command, error) {
	if len(args) == 0 {
		return Command{}, fmt.Errorf("%w: missing subcommand", ErrUsage)
	}
	cmd := Command{Name: args[0], Limit: defaultCandidateLimit}
	fs := flag.NewFlagSet("admin "+cmd.Name, flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	switch cmd.Name {
	case "candidates":
		fs.IntVar(&cmd.Limit, "limit", defaultCandidateLimit, "")
	case "links":
		fs.StringVar(&cmd.Sub, "sub", "", "")
	case "link":
		fs.StringVar(&cmd.Sub, "sub", "", "")
		fs.StringVar(&cmd.VehicleID, "vehicle", "", "")
	case "signup", "request-link":
		fs.StringVar(&cmd.Sub, "sub", "", "")
	default:
		return Command{}, fmt.Errorf("%w: unknown subcommand %q", ErrUsage, cmd.Name)
	}
	if err := fs.Parse(args[1:]); err != nil {
		return Command{}, fmt.Errorf("%w: %v", ErrUsage, err)
	}
	if fs.NArg() > 0 {
		return Command{}, fmt.Errorf("%w: unexpected argument %q", ErrUsage, fs.Arg(0))
	}

	cmd.Sub = strings.TrimSpace(cmd.Sub)
	cmd.VehicleID = strings.TrimSpace(cmd.VehicleID)
	switch cmd.Name {
	case "candidates":
		if cmd.Limit <= 0 {
			return Command{}, fmt.Errorf("%w: --limit must be positive", ErrUsage)
		}
	case "signup":
		if cmd.Sub != "" && !uuidPattern.MatchString(cmd.Sub) {
			return Command{}, fmt.Errorf("%w: --sub must be a Cognito user uuid", ErrUsage)
		}
	case "links", "link", "request-link":
		if !uuidPattern.MatchString(cmd.Sub) {
			return Command{}, fmt.Errorf("%w: --sub must be a Cognito user uuid", ErrUsage)
		}
		if cmd.Name == "link" && cmd.VehicleID == "" {
			return Command{}, fmt.Errorf("%w: --vehicle is required", ErrUsage)
		}
	}
	return cmd, nil
}

// VehicleLinker는 지정한 차량을 연결한다. *vehiclelink.Linker가 만족한다.
type VehicleLinker interface {
	LinkVehicle(ctx context.Context, tx pgx.Tx, sub, vehicleID string) (vehiclelink.Result, error)
}

// EventHandler는 사용자 이벤트 본문을 처리한다. *userevent.Processor가 만족한다.
type EventHandler interface {
	Handle(ctx context.Context, body []byte) (userevent.Event, userevent.Outcome, error)
}

// Runner는 명령을 실행한다.
type Runner struct {
	DB     *pgxpool.Pool
	Linker VehicleLinker
	// Events는 signup·request-link가 쓰는 사용자 이벤트 처리기다.
	Events EventHandler
	Out    io.Writer
	Logger *slog.Logger
}

// Run은 명령을 실행하고 결과를 Out에 쓴다. link가 실패 사유로 끝나면 오류를 돌려준다.
func (r *Runner) Run(ctx context.Context, cmd Command) error {
	switch cmd.Name {
	case "candidates":
		return r.candidates(ctx, cmd.Limit)
	case "links":
		return r.links(ctx, cmd.Sub)
	case "link":
		return r.link(ctx, cmd.Sub, cmd.VehicleID)
	case "signup":
		sub := cmd.Sub
		if sub == "" {
			sub = newUUID()
		}
		return r.event(ctx, userevent.TypeUserCreated, sub)
	case "request-link":
		return r.event(ctx, userevent.TypeVehicleLinkRequested, cmd.Sub)
	}
	return fmt.Errorf("%w: unknown subcommand %q", ErrUsage, cmd.Name)
}

func (r *Runner) candidates(ctx context.Context, limit int) error {
	rows, err := r.DB.Query(ctx, `
		SELECT t.vehicle_id, count(*), max(coalesce(t.ended_at, t.created_at))
		FROM trip t
		WHERE NOT EXISTS (SELECT 1 FROM vehicle_link l WHERE l.vehicle_id = t.vehicle_id)
		GROUP BY t.vehicle_id
		ORDER BY count(*) DESC, t.vehicle_id
		LIMIT $1`, limit)
	if err != nil {
		return fmt.Errorf("query candidates: %w", err)
	}
	defer rows.Close()

	w := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "VEHICLE_ID\tTRIPS\tLAST_TRIP_AT")
	n := 0
	for rows.Next() {
		var vehicleID string
		var trips int64
		var last time.Time
		if err := rows.Scan(&vehicleID, &trips, &last); err != nil {
			return fmt.Errorf("scan candidate: %w", err)
		}
		fmt.Fprintf(w, "%s\t%d\t%s\n", vehicleID, trips, formatTime(last))
		n++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("query candidates: %w", err)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(r.Out, "\n%d vehicle(s) shown (auto-assign picks from the top)\n", n)
	return nil
}

func (r *Runner) links(ctx context.Context, sub string) error {
	rows, err := r.DB.Query(ctx, `
		SELECT l.id, l.vehicle_id, p.public_id, p.key_version, l.linked_at
		FROM vehicle_link l
		JOIN vehicle_public_id p ON p.vehicle_id = l.vehicle_id
		WHERE l.sub = $1
		ORDER BY l.linked_at, l.id`, sub)
	if err != nil {
		return fmt.Errorf("query links: %w", err)
	}
	defer rows.Close()

	w := tabwriter.NewWriter(r.Out, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "LINK_ID\tVEHICLE_ID\tPUBLIC_ID\tKEY_VERSION\tLINKED_AT")
	n := 0
	for rows.Next() {
		var id int64
		var vehicleID, publicID string
		var keyVersion int
		var linkedAt time.Time
		if err := rows.Scan(&id, &vehicleID, &publicID, &keyVersion, &linkedAt); err != nil {
			return fmt.Errorf("scan link: %w", err)
		}
		fmt.Fprintf(w, "%d\t%s\t%s\t%d\t%s\n", id, vehicleID, publicID, keyVersion, formatTime(linkedAt))
		n++
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("query links: %w", err)
	}
	if err := w.Flush(); err != nil {
		return err
	}
	fmt.Fprintf(r.Out, "\n%d vehicle(s) linked\n", n)
	return nil
}

func (r *Runner) link(ctx context.Context, sub, vehicleID string) error {
	tx, err := r.DB.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	res, err := r.Linker.LinkVehicle(ctx, tx, sub, vehicleID)
	if err != nil {
		r.Logger.Error("admin link failed", "sub", sub, "vehicle_id", vehicleID, "err", err)
		return fmt.Errorf("link: %w", err)
	}
	if !res.Linked() {
		r.Logger.Warn("admin link refused", "sub", sub, "vehicle_id", vehicleID, "reason", string(res.Failure))
		return fmt.Errorf("not linked: %s", res.Failure)
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit: %w", err)
	}

	r.Logger.Info("admin link committed", "sub", sub, "vehicle_id", vehicleID,
		"link_id", res.LinkID, "public_id", res.PublicID.Value)
	fmt.Fprintf(r.Out, "linked: sub=%s vehicle=%s public_id=%s link_id=%d linked_at=%s\n",
		sub, res.VehicleID, res.PublicID.Value, res.LinkID, formatTime(res.LinkedAt))
	fmt.Fprintln(r.Out, "outbox VEHICLE_LINKED is pending; the relay will publish it to DynamoDB.")
	return nil
}

// event는 SQS 메시지와 같은 형식의 사용자 이벤트를 만들어 컨슈머와 같은 처리기로 처리한다.
func (r *Runner) event(ctx context.Context, typ userevent.Type, sub string) error {
	now := time.Now().UTC()
	eventID := "admin-" + newUUID()
	body, err := json.Marshal(map[string]any{
		"version":    1,
		"eventId":    eventID,
		"eventType":  typ,
		"sub":        sub,
		"occurredAt": now.Format(time.RFC3339Nano),
	})
	if err != nil {
		return err
	}

	_, outcome, err := r.Events.Handle(ctx, body)
	if err != nil {
		r.Logger.Error("admin user event failed", "event_id", eventID, "event_type", string(typ), "sub", sub, "err", err)
		return fmt.Errorf("%s: %w", typ, err)
	}
	r.Logger.Info("admin user event processed", "event_id", eventID, "event_type", string(typ), "sub", sub, "outcome", string(outcome))
	fmt.Fprintf(r.Out, "%s: sub=%s event_id=%s outcome=%s\n", typ, sub, eventID, outcome)

	if typ != userevent.TypeVehicleLinkRequested {
		return nil
	}
	if outcome == userevent.OutcomeLinkFailed {
		var reason string
		if err := r.DB.QueryRow(ctx, `SELECT coalesce(failure_reason, '') FROM user_event_inbox WHERE event_id = $1`, eventID).Scan(&reason); err != nil {
			return fmt.Errorf("load failure reason: %w", err)
		}
		return fmt.Errorf("not linked: %s", reason)
	}
	fmt.Fprintln(r.Out, "outbox VEHICLE_LINKED is pending; the relay will publish it to DynamoDB.")
	fmt.Fprintln(r.Out)
	return r.links(ctx, sub)
}

// newUUID는 무작위 UUID(v4)를 만든다.
func newUUID() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	b[6] = b[6]&0x0f | 0x40
	b[8] = b[8]&0x3f | 0x80
	return fmt.Sprintf("%x-%x-%x-%x-%x", b[0:4], b[4:6], b[6:8], b[8:10], b[10:16])
}

func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}
