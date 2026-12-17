// Package querymodel은 고객 조회용 DynamoDB 항목을 만든다. 형식은 README "메시지 계약"의 DynamoDB 절이 정본이다.
//
// 항목 값은 outbox payload가 아니라 PostgreSQL에서 직접 읽어 만든다. 첫 연결 때 과거 기록을 채울 때와
// 평소 발행할 때 같은 함수를 써서 두 경로의 결과가 같게 한다. 가명 VIN은 어떤 항목에도 넣지 않는다.
package querymodel

import (
	"fmt"
	"math"
	"time"
)

const (
	timeLayout  = "2006-01-02T15:04:05.000Z"
	dateLayout  = "2006-01-02"
	metersPerKm = 1000.0
)

// 키 접두어.
const (
	userPrefix    = "USER#"
	vehiclePrefix = "VEHICLE#"
	linkPrefix    = "LINK#"
	latestScoreSK = "SCORE#LATEST"
	reportPrefix  = "REPORT#"
	eventPrefix   = "EVENT#"
)

// Counts는 today·window 합계다.
type Counts struct {
	DistanceKm  float64 `dynamodbav:"distanceKm"`
	OverspeedKm float64 `dynamodbav:"overspeedKm"`
	Accel       int64   `dynamodbav:"accel"`
	Brake       int64   `dynamodbav:"brake"`
	Turn        int64   `dynamodbav:"turn"`
}

// LinkItem은 사용자–차량 연결 항목이다.
type LinkItem struct {
	PK           string  `dynamodbav:"pk"`
	SK           string  `dynamodbav:"sk"`
	Sub          string  `dynamodbav:"sub"`
	PublicID     string  `dynamodbav:"publicId"`
	LinkedAt     string  `dynamodbav:"linkedAt"`
	Version      int64   `dynamodbav:"version"`
	VehicleModel *string `dynamodbav:"vehicleModel,omitempty"`
	PlateNumber  *string `dynamodbav:"plateNumber,omitempty"`
}

// LatestScoreItem은 차량 최신 점수 항목이다. score·penalty·scoreChange는 없으면 NULL로 쓴다.
type LatestScoreItem struct {
	PK          string   `dynamodbav:"pk"`
	SK          string   `dynamodbav:"sk"`
	ReportID    int64    `dynamodbav:"reportId"`
	PublicID    string   `dynamodbav:"publicId"`
	ReportDate  string   `dynamodbav:"reportDate"`
	Score       *float64 `dynamodbav:"score"`
	Penalty     *float64 `dynamodbav:"penalty"`
	ScoreChange *float64 `dynamodbav:"scoreChange"`
	Today       Counts   `dynamodbav:"today"`
	Window      Counts   `dynamodbav:"window"`
}

// ReportItem은 날짜별 리포트 이력 항목이다.
type ReportItem struct {
	PK         string   `dynamodbav:"pk"`
	SK         string   `dynamodbav:"sk"`
	ReportID   int64    `dynamodbav:"reportId"`
	PublicID   string   `dynamodbav:"publicId"`
	ReportDate string   `dynamodbav:"reportDate"`
	Score      *float64 `dynamodbav:"score"`
	Today      Counts   `dynamodbav:"today"`
	Window     Counts   `dynamodbav:"window"`
}

// EventItem은 개별 운전 이벤트 항목이다. overspeedKm는 OVERSPEED일 때만 넣는다.
type EventItem struct {
	PK          string   `dynamodbav:"pk"`
	SK          string   `dynamodbav:"sk"`
	EventID     int64    `dynamodbav:"eventId"`
	PublicID    string   `dynamodbav:"publicId"`
	Type        string   `dynamodbav:"type"`
	StartedAt   string   `dynamodbav:"startedAt"`
	EndedAt     string   `dynamodbav:"endedAt"`
	OverspeedKm *float64 `dynamodbav:"overspeedKm,omitempty"`
}

// Link는 vehicle_link 행 값이다.
type Link struct {
	ID           int64
	Sub          string
	VehicleID    string
	PublicID     string
	Version      int64
	LinkedAt     time.Time
	VehicleModel *string
	PlateNumber  *string
}

// Report는 vehicle_score_report 행 값이다.
type Report struct {
	ID          int64
	VehicleID   string
	ReportDate  time.Time
	Score       *float64
	Penalty     *float64
	ScoreChange *float64
	Today       Tally
	Window      Tally
}

// Tally는 리포트의 today_*·window_* 원래 값이다.
type Tally struct {
	DistanceM   int64
	OverspeedKm float64
	Accel       int64
	Brake       int64
	Turn        int64
}

// Event는 driving_event 행 값이다.
type Event struct {
	ID          int64
	TripID      int64
	VehicleID   string
	Type        string
	StartedAt   time.Time
	EndedAt     time.Time
	OverspeedKm float64
}

// NewLinkItem은 연결 항목을 만든다.
func NewLinkItem(l Link) LinkItem {
	return LinkItem{
		PK:           userPrefix + l.Sub,
		SK:           linkPrefix + l.PublicID,
		Sub:          l.Sub,
		PublicID:     l.PublicID,
		LinkedAt:     formatTime(l.LinkedAt),
		Version:      l.Version,
		VehicleModel: l.VehicleModel,
		PlateNumber:  l.PlateNumber,
	}
}

// NewLatestScoreItem은 최신 점수 항목을 만든다.
func NewLatestScoreItem(publicID string, r Report) LatestScoreItem {
	return LatestScoreItem{
		PK:          vehiclePrefix + publicID,
		SK:          latestScoreSK,
		ReportID:    r.ID,
		PublicID:    publicID,
		ReportDate:  r.ReportDate.Format(dateLayout),
		Score:       r.Score,
		Penalty:     r.Penalty,
		ScoreChange: r.ScoreChange,
		Today:       counts(r.Today),
		Window:      counts(r.Window),
	}
}

// NewReportItem은 리포트 이력 항목을 만든다.
func NewReportItem(publicID string, r Report) ReportItem {
	return ReportItem{
		PK:         vehiclePrefix + publicID,
		SK:         fmt.Sprintf("%s%s#%020d", reportPrefix, r.ReportDate.Format(dateLayout), r.ID),
		ReportID:   r.ID,
		PublicID:   publicID,
		ReportDate: r.ReportDate.Format(dateLayout),
		Score:      r.Score,
		Today:      counts(r.Today),
		Window:     counts(r.Window),
	}
}

// NewEventItem은 개별 이벤트 항목을 만든다.
func NewEventItem(publicID string, e Event) EventItem {
	item := EventItem{
		PK:        vehiclePrefix + publicID,
		SK:        fmt.Sprintf("%s%s#%020d", eventPrefix, formatTime(e.StartedAt), e.ID),
		EventID:   e.ID,
		PublicID:  publicID,
		Type:      e.Type,
		StartedAt: formatTime(e.StartedAt),
		EndedAt:   formatTime(e.EndedAt),
	}
	if e.Type == "OVERSPEED" {
		km := round1(e.OverspeedKm)
		item.OverspeedKm = &km
	}
	return item
}

func counts(t Tally) Counts {
	return Counts{
		DistanceKm:  round1(float64(t.DistanceM) / metersPerKm),
		OverspeedKm: round1(t.OverspeedKm),
		Accel:       t.Accel,
		Brake:       t.Brake,
		Turn:        t.Turn,
	}
}

// round1은 소수 첫째 자리로 반올림한다(0.05는 올림).
func round1(v float64) float64 {
	return math.Round(v*10) / 10
}

func formatTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}
