package querymodel

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// ErrNotFound는 outbox가 가리키는 행이 없는 경우다. 다시 해도 같으므로 영구 오류로 다룬다.
var ErrNotFound = errors.New("referenced row not found")

// Querier는 *pgxpool.Pool과 pgx.Tx가 함께 만족하는 쿼리 인터페이스다.
type Querier interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
}

// LoadLink는 vehicle_link 행과 그 차량의 공개 ID를 읽는다.
func LoadLink(ctx context.Context, q Querier, linkID int64) (Link, error) {
	var l Link
	err := q.QueryRow(ctx, `
		SELECT l.id, l.sub::text, l.vehicle_id, p.public_id, l.version, l.linked_at, l.vehicle_model, l.plate_number
		FROM vehicle_link l
		JOIN vehicle_public_id p ON p.vehicle_id = l.vehicle_id
		WHERE l.id = $1`, linkID,
	).Scan(&l.ID, &l.Sub, &l.VehicleID, &l.PublicID, &l.Version, &l.LinkedAt, &l.VehicleModel, &l.PlateNumber)
	if errors.Is(err, pgx.ErrNoRows) {
		return Link{}, fmt.Errorf("vehicle_link %d: %w", linkID, ErrNotFound)
	}
	if err != nil {
		return Link{}, fmt.Errorf("load vehicle_link %d: %w", linkID, err)
	}
	return l, nil
}

// LinkedPublicID는 차량이 사용자에게 연결돼 있으면 공개 ID를 돌려준다. 연결 전이면 linked=false다.
func LinkedPublicID(ctx context.Context, q Querier, vehicleID string) (publicID string, linked bool, err error) {
	err = q.QueryRow(ctx, `
		SELECT p.public_id
		FROM vehicle_link l
		JOIN vehicle_public_id p ON p.vehicle_id = l.vehicle_id
		WHERE l.vehicle_id = $1`, vehicleID,
	).Scan(&publicID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", false, nil
	}
	if err != nil {
		return "", false, fmt.Errorf("load public id: %w", err)
	}
	return publicID, true, nil
}

const reportColumns = `
	id, vehicle_id, report_date, score, penalty, score_change,
	today_distance_m, today_overspeed_km, today_accel_count, today_brake_count, today_turn_count,
	window_distance_m, window_overspeed_km, window_accel_count, window_brake_count, window_turn_count`

func scanReport(row pgx.Row) (Report, error) {
	var r Report
	err := row.Scan(&r.ID, &r.VehicleID, &r.ReportDate, &r.Score, &r.Penalty, &r.ScoreChange,
		&r.Today.DistanceM, &r.Today.OverspeedKm, &r.Today.Accel, &r.Today.Brake, &r.Today.Turn,
		&r.Window.DistanceM, &r.Window.OverspeedKm, &r.Window.Accel, &r.Window.Brake, &r.Window.Turn)
	return r, err
}

// LoadReport는 vehicle_score_report 행 하나를 읽는다.
func LoadReport(ctx context.Context, q Querier, reportID int64) (Report, error) {
	r, err := scanReport(q.QueryRow(ctx, `SELECT `+reportColumns+` FROM vehicle_score_report WHERE id = $1`, reportID))
	if errors.Is(err, pgx.ErrNoRows) {
		return Report{}, fmt.Errorf("vehicle_score_report %d: %w", reportID, ErrNotFound)
	}
	if err != nil {
		return Report{}, fmt.Errorf("load vehicle_score_report %d: %w", reportID, err)
	}
	return r, nil
}

// ReportsForVehicle은 차량의 모든 리포트를 id 순서로 읽는다.
func ReportsForVehicle(ctx context.Context, q Querier, vehicleID string) ([]Report, error) {
	rows, err := q.Query(ctx, `SELECT `+reportColumns+` FROM vehicle_score_report WHERE vehicle_id = $1 ORDER BY id`, vehicleID)
	if err != nil {
		return nil, fmt.Errorf("load reports: %w", err)
	}
	defer rows.Close()
	var out []Report
	for rows.Next() {
		r, err := scanReport(rows)
		if err != nil {
			return nil, fmt.Errorf("scan report: %w", err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

const eventColumns = `id, trip_id, vehicle_id, event_type, started_at, ended_at, overspeed_km`

func collectEvents(rows pgx.Rows, err error) ([]Event, error) {
	if err != nil {
		return nil, fmt.Errorf("load driving events: %w", err)
	}
	defer rows.Close()
	var out []Event
	for rows.Next() {
		var e Event
		if err := rows.Scan(&e.ID, &e.TripID, &e.VehicleID, &e.Type, &e.StartedAt, &e.EndedAt, &e.OverspeedKm); err != nil {
			return nil, fmt.Errorf("scan driving event: %w", err)
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

// EventsForTrip은 trip 하나의 개별 운전 이벤트를 읽는다.
func EventsForTrip(ctx context.Context, q Querier, tripID int64) ([]Event, error) {
	return collectEvents(q.Query(ctx, `SELECT `+eventColumns+` FROM driving_event WHERE trip_id = $1 ORDER BY started_at, id`, tripID))
}

// EventsForVehicle은 차량의 모든 개별 운전 이벤트를 읽는다.
func EventsForVehicle(ctx context.Context, q Querier, vehicleID string) ([]Event, error) {
	return collectEvents(q.Query(ctx, `SELECT `+eventColumns+` FROM driving_event WHERE vehicle_id = $1 ORDER BY started_at, id`, vehicleID))
}

// TripVehicle은 trip의 차량(가명 VIN)을 읽는다.
func TripVehicle(ctx context.Context, q Querier, tripID int64) (string, error) {
	var vehicleID string
	err := q.QueryRow(ctx, `SELECT vehicle_id FROM trip WHERE id = $1`, tripID).Scan(&vehicleID)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("trip %d: %w", tripID, ErrNotFound)
	}
	if err != nil {
		return "", fmt.Errorf("load trip %d: %w", tripID, err)
	}
	return vehicleID, nil
}
