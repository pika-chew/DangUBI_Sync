package querymodel

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// fakeBatchAPI는 BatchWriteItem 호출을 기록한다. unprocessed번째 호출까지는 묶음의 첫 항목을 처리하지 못한 것으로 돌려준다.
type fakeBatchAPI struct {
	mu          sync.Mutex
	sizes       []int
	written     map[string]bool
	unprocessed int
	err         error
}

func (f *fakeBatchAPI) PutItem(context.Context, *dynamodb.PutItemInput, ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error) {
	return &dynamodb.PutItemOutput{}, nil
}

func (f *fakeBatchAPI) BatchWriteItem(_ context.Context, in *dynamodb.BatchWriteItemInput, _ ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.err != nil {
		return nil, f.err
	}
	reqs := in.RequestItems["t"]
	f.sizes = append(f.sizes, len(reqs))
	if f.written == nil {
		f.written = map[string]bool{}
	}
	out := &dynamodb.BatchWriteItemOutput{}
	for i, r := range reqs {
		if i == 0 && f.unprocessed > 0 {
			f.unprocessed--
			out.UnprocessedItems = map[string][]types.WriteRequest{"t": {r}}
			continue
		}
		f.written[r.PutRequest.Item["sk"].(*types.AttributeValueMemberS).Value] = true
	}
	return out, nil
}

func events(n int) []EventItem {
	start := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	items := make([]EventItem, n)
	for i := range n {
		items[i] = NewEventItem("pid", Event{ID: int64(i + 1), Type: "BRAKE", StartedAt: start, EndedAt: start})
	}
	return items
}

func newFakeWriter(api DynamoAPI) *Writer {
	w := NewWriter(api, "t")
	w.retryWait = time.Millisecond
	return w
}

func TestPutEvents_25개씩_나눠_모두_쓴다(t *testing.T) {
	api := &fakeBatchAPI{}
	if err := newFakeWriter(api).PutEvents(context.Background(), events(60)); err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, n := range api.sizes {
		if n > 25 {
			t.Errorf("batch of %d items", n)
		}
		total += n
	}
	if len(api.sizes) != 3 || total != 60 || len(api.written) != 60 {
		t.Errorf("sizes = %v, written = %d", api.sizes, len(api.written))
	}
}

func TestPutEvents_처리되지_못한_항목은_다시_보낸다(t *testing.T) {
	api := &fakeBatchAPI{unprocessed: 3}
	if err := newFakeWriter(api).PutReports(context.Background(), []ReportItem{
		NewReportItem("pid", Report{ID: 1}), NewReportItem("pid", Report{ID: 2}),
	}); err != nil {
		t.Fatal(err)
	}
	if len(api.written) != 2 || len(api.sizes) != 4 {
		t.Errorf("written = %v, calls = %v", api.written, api.sizes)
	}
}

func TestPutEvents_계속_처리되지_않으면_오류다(t *testing.T) {
	api := &fakeBatchAPI{unprocessed: 1000}
	err := newFakeWriter(api).PutEvents(context.Background(), events(1))
	if err == nil || !strings.Contains(err.Error(), "unprocessed") {
		t.Fatalf("err = %v", err)
	}
	if len(api.sizes) != unprocessedAttempts {
		t.Errorf("attempts = %d, want %d", len(api.sizes), unprocessedAttempts)
	}
}

func TestPutEvents_요청_오류를_돌려주고_빈_목록은_호출하지_않는다(t *testing.T) {
	api := &fakeBatchAPI{err: errors.New("network")}
	w := newFakeWriter(api)
	if err := w.PutEvents(context.Background(), events(30)); err == nil {
		t.Fatal("expected error")
	}
	api.err = nil
	api.sizes = nil
	if err := w.PutEvents(context.Background(), nil); err != nil || len(api.sizes) != 0 {
		t.Errorf("empty: err = %v, calls = %v", err, api.sizes)
	}
}
