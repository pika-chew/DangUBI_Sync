package userevent

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

// fakeSQS는 미리 넣은 배치를 차례로 돌려주고, 다 쓰면 cancel을 불러 Run을 끝낸다.
type fakeSQS struct {
	mu         sync.Mutex
	batches    [][]types.Message
	receiveErr []error
	deleted    []string
	deleteErr  error
	cancel     context.CancelFunc
	lastInput  *sqs.ReceiveMessageInput
}

func (f *fakeSQS) ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, _ ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lastInput = in
	if len(f.receiveErr) > 0 {
		err := f.receiveErr[0]
		f.receiveErr = f.receiveErr[1:]
		return nil, err
	}
	if len(f.batches) == 0 {
		f.cancel()
		return nil, ctx.Err()
	}
	b := f.batches[0]
	f.batches = f.batches[1:]
	return &sqs.ReceiveMessageOutput{Messages: b}, nil
}

func (f *fakeSQS) DeleteMessage(_ context.Context, in *sqs.DeleteMessageInput, _ ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.deleteErr != nil {
		return nil, f.deleteErr
	}
	f.deleted = append(f.deleted, aws.ToString(in.ReceiptHandle))
	return &sqs.DeleteMessageOutput{}, nil
}

// fakeHandler는 본문 문자열로 결과를 정한다: "ok", "dup", "retry", "bad".
type fakeHandler struct {
	mu      sync.Mutex
	handled []string
	ctxErr  []error
}

func (h *fakeHandler) Handle(ctx context.Context, body []byte) (Event, Outcome, error) {
	h.mu.Lock()
	h.handled = append(h.handled, string(body))
	h.ctxErr = append(h.ctxErr, ctx.Err())
	h.mu.Unlock()
	kind, _, _ := strings.Cut(string(body), ":")
	switch kind {
	case "ok":
		return Event{ID: string(body)}, OutcomeProcessed, nil
	case "dup":
		return Event{ID: string(body)}, OutcomeDuplicate, nil
	case "retry":
		return Event{ID: string(body)}, "", errors.New("db down")
	default:
		return Event{}, "", fmt.Errorf("%w: test", ErrMalformed)
	}
}

func msg(id, group, body string) types.Message {
	return types.Message{
		MessageId:     aws.String(id),
		ReceiptHandle: aws.String("rh-" + id),
		Body:          aws.String(body),
		Attributes: map[string]string{
			string(types.MessageSystemAttributeNameMessageGroupId):          group,
			string(types.MessageSystemAttributeNameApproximateReceiveCount): "1",
		},
	}
}

func runConsumer(t *testing.T, f *fakeSQS, h Handler) (*Consumer, *bytes.Buffer) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	f.cancel = cancel
	var logs bytes.Buffer
	c := NewConsumer(f, "https://sqs.example/user-events.fifo", h, slog.New(slog.NewJSONHandler(&logs, nil)), prometheus.NewRegistry())
	c.sleep = func(ctx context.Context, d time.Duration) error { return ctx.Err() }

	done := make(chan error, 1)
	go func() { done <- c.Run(ctx) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Run: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not finish")
	}
	return c, &logs
}

func TestConsumer_처리한_메시지만_지운다(t *testing.T) {
	f := &fakeSQS{batches: [][]types.Message{{
		msg("1", "u1", "ok:1"),
		msg("2", "u2", "dup:2"),
		msg("3", "u3", "retry:3"),
		msg("4", "u4", "bad:4"),
	}}}
	c, _ := runConsumer(t, f, &fakeHandler{})

	if got, want := strings.Join(f.deleted, ","), "rh-1,rh-2"; got != want {
		t.Errorf("deleted = %s, want %s", got, want)
	}
	for outcome, want := range map[string]float64{"processed": 1, "duplicate": 1, "retry": 1, "malformed": 1} {
		if got := testutil.ToFloat64(c.metrics.outcomes.WithLabelValues(outcome)); got != want {
			t.Errorf("outcome %s = %v, want %v", outcome, got, want)
		}
	}
}

func TestConsumer_남긴_메시지_뒤의_같은_사용자_메시지는_처리하지_않는다(t *testing.T) {
	f := &fakeSQS{batches: [][]types.Message{{
		msg("1", "userA", "retry:1"),
		msg("2", "userB", "ok:2"),
		msg("3", "userA", "ok:3"), // userA의 1번이 남았으므로 순서를 지키려면 처리하면 안 된다
		msg("4", "userB", "ok:4"),
	}}}
	h := &fakeHandler{}
	c, _ := runConsumer(t, f, h)

	if got, want := strings.Join(h.handled, ","), "retry:1,ok:2,ok:4"; got != want {
		t.Errorf("handled = %s, want %s", got, want)
	}
	if got, want := strings.Join(f.deleted, ","), "rh-2,rh-4"; got != want {
		t.Errorf("deleted = %s, want %s", got, want)
	}
	if got := testutil.ToFloat64(c.metrics.outcomes.WithLabelValues("deferred")); got != 1 {
		t.Errorf("deferred = %v, want 1", got)
	}
}

func TestConsumer_롱폴링으로_그룹ID와_수신횟수를_함께_받는다(t *testing.T) {
	f := &fakeSQS{batches: [][]types.Message{{}}}
	runConsumer(t, f, &fakeHandler{})

	in := f.lastInput
	if in.WaitTimeSeconds != 20 || in.MaxNumberOfMessages != 10 {
		t.Errorf("wait=%d max=%d", in.WaitTimeSeconds, in.MaxNumberOfMessages)
	}
	attrs := fmt.Sprint(in.MessageSystemAttributeNames)
	if !strings.Contains(attrs, "MessageGroupId") || !strings.Contains(attrs, "ApproximateReceiveCount") {
		t.Errorf("attributes = %s", attrs)
	}
}

func TestConsumer_삭제가_실패해도_멈추지_않고_다음_메시지를_처리한다(t *testing.T) {
	f := &fakeSQS{deleteErr: errors.New("throttled"), batches: [][]types.Message{{
		msg("1", "u1", "ok:1"),
		msg("2", "u1", "ok:2"),
	}}}
	h := &fakeHandler{}
	c, _ := runConsumer(t, f, h)

	if len(h.handled) != 2 {
		t.Errorf("handled = %v, want both", h.handled)
	}
	if got := testutil.ToFloat64(c.metrics.deleteErrors); got != 2 {
		t.Errorf("delete errors = %v, want 2", got)
	}
}

func TestConsumer_수신_오류는_기다렸다가_다시_받는다(t *testing.T) {
	f := &fakeSQS{
		receiveErr: []error{errors.New("network"), errors.New("network")},
		batches:    [][]types.Message{{msg("1", "u1", "ok:1")}},
	}
	c, _ := runConsumer(t, f, &fakeHandler{})

	if got := testutil.ToFloat64(c.metrics.receiveErrors); got != 2 {
		t.Errorf("receive errors = %v, want 2", got)
	}
	if len(f.deleted) != 1 {
		t.Errorf("deleted = %v, want message processed after errors", f.deleted)
	}
}

func TestConsumer_종료_신호가_와도_받은_메시지는_끝까지_처리한다(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := &fakeSQS{cancel: cancel}
	h := &fakeHandler{}
	c := NewConsumer(f, "q", h, slog.New(slog.NewTextHandler(&bytes.Buffer{}, nil)), prometheus.NewRegistry())

	cancel() // 메시지를 받은 직후 종료 신호가 온 상황
	c.handleBatch(ctx, []types.Message{msg("1", "u1", "ok:1")})

	if h.ctxErr[0] != nil {
		t.Errorf("handler ctx was cancelled: %v", h.ctxErr[0])
	}
	if len(f.deleted) != 1 {
		t.Errorf("message not deleted after shutdown signal")
	}
}

func TestConsumer_형식_오류_로그에_본문을_남기지_않는다(t *testing.T) {
	f := &fakeSQS{batches: [][]types.Message{{msg("1", "u1", "bad:"+validSub)}}}
	_, logs := runConsumer(t, f, &fakeHandler{})

	if strings.Contains(logs.String(), validSub) {
		t.Errorf("log leaks body: %s", logs)
	}
	if !strings.Contains(logs.String(), "malformed user event left for DLQ") {
		t.Errorf("missing malformed log: %s", logs)
	}
}
