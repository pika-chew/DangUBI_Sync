// Package publish는 outbox 이벤트 종류별 처리기다. PostgreSQL에서 값을 읽어 DynamoDB 조회 항목으로 쓴다.
//
// 연결 전 차량의 리포트·이벤트는 SKIPPED로 넘기고, 차량이 처음 연결될 때 VEHICLE_LINKED 처리기가
// 그 차량의 과거 리포트·이벤트를 모두 채운다. 같은 항목을 여러 번 써도 결과가 같다(querymodel.Writer 참고).
package publish

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/pika-chew/DangUBI_Sync/internal/outbox"
	"github.com/pika-chew/DangUBI_Sync/internal/querymodel"
	"github.com/pika-chew/DangUBI_Sync/internal/vehiclelink"
)

// 이벤트 종류 (CronJob OutboxEventType).
const (
	EventVehicleLinked        = "VEHICLE_LINKED"
	EventVehicleScoreReported = "VEHICLE_SCORE_REPORTED"
	EventTripEventsRecorded   = "TRIP_EVENTS_RECORDED"
)

const skipNotLinked = "vehicle not linked to a user yet; backfilled on first link"

// Store는 조회 항목 저장소다. *querymodel.Writer가 만족한다.
type Store interface {
	PutLink(ctx context.Context, item querymodel.LinkItem) error
	PutLatestScore(ctx context.Context, item querymodel.LatestScoreItem) error
	PutReports(ctx context.Context, items []querymodel.ReportItem) error
	PutEvents(ctx context.Context, items []querymodel.EventItem) error
}

// Handlers는 outbox 처리기 묶음이다.
type Handlers struct {
	store Store
}

// NewHandlers는 처리기 묶음을 만든다.
func NewHandlers(store Store) *Handlers {
	return &Handlers{store: store}
}

// Map은 Relay에 넘길 이벤트 종류 → 처리기다.
func (h *Handlers) Map() map[string]outbox.Handler {
	return map[string]outbox.Handler{
		EventVehicleLinked:        outbox.HandlerFunc(h.vehicleLinked),
		EventVehicleScoreReported: outbox.HandlerFunc(h.scoreReported),
		EventTripEventsRecorded:   outbox.HandlerFunc(h.tripEventsRecorded),
	}
}

// vehicleLinked는 연결 항목을 쓰고, 그 차량의 과거 리포트·이벤트를 채운다.
// aggregate_id는 vehicle_link.id다.
func (h *Handlers) vehicleLinked(ctx context.Context, tx pgx.Tx, row outbox.Row) (outbox.Result, error) {
	link, err := querymodel.LoadLink(ctx, tx, row.AggregateID)
	if err != nil {
		return outbox.Result{}, classify(err)
	}
	var metadata vehiclelink.Metadata
	if err := json.Unmarshal([]byte(row.Payload), &metadata); err != nil {
		return outbox.Result{}, outbox.Permanent(errors.New("invalid VEHICLE_LINKED payload"))
	}
	item := querymodel.NewLinkItem(link)
	item.VehicleModel = metadata.VehicleModel
	item.PlateNumber = metadata.PlateNumber
	if err := h.store.PutLink(ctx, item); err != nil {
		return outbox.Result{}, err
	}
	if err := h.backfill(ctx, tx, link.VehicleID, link.PublicID); err != nil {
		return outbox.Result{}, fmt.Errorf("backfill: %w", err)
	}
	return outbox.Published(), nil
}

// scoreReported는 리포트 이력과 최신 점수를 쓴다. aggregate_id는 vehicle_score_report.id다.
// 연결 전 차량이면 SKIPPED로 넘기고, 연결될 때 vehicleLinked가 채운다.
func (h *Handlers) scoreReported(ctx context.Context, tx pgx.Tx, row outbox.Row) (outbox.Result, error) {
	report, err := querymodel.LoadReport(ctx, tx, row.AggregateID)
	if err != nil {
		return outbox.Result{}, classify(err)
	}
	publicID, linked, err := querymodel.LinkedPublicID(ctx, tx, report.VehicleID)
	if err != nil {
		return outbox.Result{}, err
	}
	if !linked {
		return outbox.Skipped(skipNotLinked), nil
	}
	if err := h.store.PutReports(ctx, []querymodel.ReportItem{querymodel.NewReportItem(publicID, report)}); err != nil {
		return outbox.Result{}, err
	}
	if err := h.store.PutLatestScore(ctx, querymodel.NewLatestScoreItem(publicID, report)); err != nil {
		return outbox.Result{}, err
	}
	return outbox.Published(), nil
}

// tripEventsRecorded는 trip 하나의 개별 운전 이벤트를 쓴다. aggregate_id는 trip.id다.
// 연결 전 차량이면 SKIPPED로 넘기고, 연결될 때 vehicleLinked가 채운다.
func (h *Handlers) tripEventsRecorded(ctx context.Context, tx pgx.Tx, row outbox.Row) (outbox.Result, error) {
	vehicleID, err := querymodel.TripVehicle(ctx, tx, row.AggregateID)
	if err != nil {
		return outbox.Result{}, classify(err)
	}
	publicID, linked, err := querymodel.LinkedPublicID(ctx, tx, vehicleID)
	if err != nil {
		return outbox.Result{}, err
	}
	if !linked {
		return outbox.Skipped(skipNotLinked), nil
	}
	events, err := querymodel.EventsForTrip(ctx, tx, row.AggregateID)
	if err != nil {
		return outbox.Result{}, err
	}
	if err := h.store.PutEvents(ctx, eventItems(publicID, events)); err != nil {
		return outbox.Result{}, err
	}
	return outbox.Published(), nil
}

// backfill은 차량의 모든 리포트(이력 + 최신 점수)와 개별 이벤트를 쓴다.
// 연결 전에 SKIPPED로 넘긴 항목을 채우는 용도다. 이미 쓴 항목은 같은 값으로 다시 쓴다.
func (h *Handlers) backfill(ctx context.Context, q querymodel.Querier, vehicleID, publicID string) error {
	reports, err := querymodel.ReportsForVehicle(ctx, q, vehicleID)
	if err != nil {
		return err
	}
	items := make([]querymodel.ReportItem, len(reports))
	for i, r := range reports {
		items[i] = querymodel.NewReportItem(publicID, r)
	}
	if err := h.store.PutReports(ctx, items); err != nil {
		return err
	}
	if len(reports) > 0 {
		// id 순서로 읽었으므로 마지막이 최신이다.
		if err := h.store.PutLatestScore(ctx, querymodel.NewLatestScoreItem(publicID, reports[len(reports)-1])); err != nil {
			return err
		}
	}

	events, err := querymodel.EventsForVehicle(ctx, q, vehicleID)
	if err != nil {
		return err
	}
	return h.store.PutEvents(ctx, eventItems(publicID, events))
}

func eventItems(publicID string, events []querymodel.Event) []querymodel.EventItem {
	items := make([]querymodel.EventItem, len(events))
	for i, e := range events {
		items[i] = querymodel.NewEventItem(publicID, e)
	}
	return items
}

// classify는 다시 해도 같은 오류(가리키는 행이 없음)를 영구 오류로 표시한다.
func classify(err error) error {
	if errors.Is(err, querymodel.ErrNotFound) {
		return outbox.Permanent(err)
	}
	return err
}
