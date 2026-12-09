// Package admin은 시연 준비용 개발자 명령이다. Sync 파드 안에서 kubectl exec로 실행한다.
//
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin candidates
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin links --sub <sub>
//	kubectl exec -n dangubi deploy/dangubi-sync -- /dangubi-sync admin link --sub <sub> --vehicle <VIN>
//
// 연결은 자동 배정과 같은 vehiclelink 경로를 쓴다(상한, 재배정 금지, 공개 ID 발급, outbox 기록).
// 연결은 되돌릴 수 없으므로 link는 대상과 결과를 감사 로그로 남긴다.
// 가명 VIN은 프라이빗 쪽 정보라 이 명령의 출력에는 나오지만, AWS로 나가는 데이터에는 들어가지 않는다.
package admin

import (
	"context"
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

	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

const defaultCandidateLimit = 50

// Usage는 admin 명령 사용법이다.
const Usage = `usage:
  dangubi-sync admin candidates [--limit N]           연결되지 않은 차량과 trip 수 (trip이 많은 순)
  dangubi-sync admin links --sub <sub>                사용자에게 연결된 차량
  dangubi-sync admin link --sub <sub> --vehicle <VIN> 지정한 차량을 사용자에게 연결 (되돌릴 수 없음)
`

// ErrUsage는 명령 인자가 잘못된 경우다.
var ErrUsage = errors.New("invalid admin command")

var uuidPattern = regexp.MustCompile(`^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$`)

// Command는 해석한 admin 명령이다.
type Command struct {
	Name      string // candidates, links, link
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
	case "links", "link":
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

// Runner는 명령을 실행한다.
type Runner struct {
	DB     *pgxpool.Pool
	Linker VehicleLinker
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

func formatTime(t time.Time) string {
	return t.UTC().Format("2006-01-02T15:04:05.000Z")
}
