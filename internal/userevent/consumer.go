package userevent

import (
	"context"
	"errors"
	"log/slog"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
	"github.com/aws/aws-sdk-go-v2/service/sqs/types"
	"github.com/prometheus/client_golang/prometheus"
)

const (
	waitTimeSeconds = 20 // 롱 폴링. 큐의 receive_wait_time_seconds와 같다.
	// 한 번에 하나만 받는다. 받은 메시지는 모두 받는 순간부터 가시성 타임아웃(60초)이 흐르므로,
	// 여러 개를 받아 차례로 처리하면 뒤 메시지는 처리 전에 다시 보이게 된다(수신 횟수 증가, 삭제 실패).
	// 하나씩 받으면 처리(30초)와 삭제(10초)가 항상 60초 안에 끝난다. 가입·연결 요청은 양이 적어 처리량 문제가 없고,
	// 같은 사용자(MessageGroupId)의 순서는 FIFO 큐가 지킨다(앞 메시지를 지우기 전에는 뒤 메시지를 주지 않는다).
	maxMessages = 1
	// 메시지 하나를 처리할 최대 시간. handleTimeout + deleteTimeout이 가시성 타임아웃보다 짧아야 한다.
	handleTimeout = 30 * time.Second
	deleteTimeout = 10 * time.Second

	minBackoff = time.Second
	maxBackoff = 30 * time.Second
)

// SQSAPI는 컨슈머가 쓰는 SQS 호출이다. *sqs.Client가 만족한다.
type SQSAPI interface {
	ReceiveMessage(ctx context.Context, in *sqs.ReceiveMessageInput, opts ...func(*sqs.Options)) (*sqs.ReceiveMessageOutput, error)
	DeleteMessage(ctx context.Context, in *sqs.DeleteMessageInput, opts ...func(*sqs.Options)) (*sqs.DeleteMessageOutput, error)
}

// Handler는 메시지 본문 하나를 처리한다. *Processor가 만족한다.
type Handler interface {
	Handle(ctx context.Context, body []byte) (Event, Outcome, error)
}

// Consumer는 user-events.fifo를 롱 폴링해 메시지를 처리하고, 처리가 끝난 메시지만 지운다.
type Consumer struct {
	sqs      SQSAPI
	queueURL string
	handler  Handler
	logger   *slog.Logger
	metrics  *consumerMetrics
	sleep    func(ctx context.Context, d time.Duration) error
}

// NewConsumer는 Consumer를 만들고 메트릭을 reg에 등록한다.
func NewConsumer(api SQSAPI, queueURL string, h Handler, logger *slog.Logger, reg prometheus.Registerer) *Consumer {
	return &Consumer{
		sqs:      api,
		queueURL: queueURL,
		handler:  h,
		logger:   logger,
		metrics:  newConsumerMetrics(reg),
		sleep:    sleepCtx,
	}
}

// Run은 ctx가 끝날 때까지 메시지를 받는다. 받은 메시지는 ctx가 끝나도 마저 처리한 뒤 돌아온다.
func (c *Consumer) Run(ctx context.Context) error {
	backoff := minBackoff
	for ctx.Err() == nil {
		out, err := c.sqs.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
			QueueUrl:            aws.String(c.queueURL),
			MaxNumberOfMessages: maxMessages,
			WaitTimeSeconds:     waitTimeSeconds,
			MessageSystemAttributeNames: []types.MessageSystemAttributeName{
				types.MessageSystemAttributeNameApproximateReceiveCount,
			},
		})
		if err != nil {
			if ctx.Err() != nil {
				break
			}
			c.metrics.receiveErrors.Inc()
			c.logger.Warn("sqs receive failed", "err", err, "retry_in", backoff.String())
			if c.sleep(ctx, backoff) != nil {
				break
			}
			backoff = min(backoff*2, maxBackoff)
			continue
		}
		backoff = minBackoff
		for _, m := range out.Messages {
			c.handleOne(ctx, m)
		}
	}
	return nil
}

// handleOne은 메시지 하나를 처리하고, 지웠으면 true를 돌려준다.
// 종료 신호가 와도 처리 중인 메시지는 끝까지 처리한다(커밋 후 삭제가 끊기지 않게).
func (c *Consumer) handleOne(ctx context.Context, m types.Message) bool {
	msgID := aws.ToString(m.MessageId)
	receiveCount := m.Attributes[string(types.MessageSystemAttributeNameApproximateReceiveCount)]
	log := c.logger.With("message_id", msgID, "receive_count", receiveCount)

	hctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), handleTimeout)
	ev, outcome, err := c.handler.Handle(hctx, []byte(aws.ToString(m.Body)))
	cancel()
	if err != nil {
		if errors.Is(err, ErrMalformed) {
			c.metrics.outcomes.WithLabelValues("malformed").Inc()
			// 본문에는 사용자 식별자가 있으므로 로그에 남기지 않는다. DLQ에서 확인한다.
			log.Error("malformed user event left for DLQ", "err", err)
			return false
		}
		c.metrics.outcomes.WithLabelValues("retry").Inc()
		log.Warn("user event will be retried", "event_id", ev.ID, "event_type", ev.Type, "err", err)
		return false
	}

	dctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), deleteTimeout)
	_, err = c.sqs.DeleteMessage(dctx, &sqs.DeleteMessageInput{
		QueueUrl:      aws.String(c.queueURL),
		ReceiptHandle: m.ReceiptHandle,
	})
	cancel()
	if err != nil {
		// DB에는 이미 반영됐다. 다시 받으면 inbox가 중복으로 걸러 낸다.
		c.metrics.deleteErrors.Inc()
		log.Warn("sqs delete failed after commit; will be deduplicated", "event_id", ev.ID, "err", err)
	}

	c.metrics.outcomes.WithLabelValues(string(outcome)).Inc()
	log.Info("user event handled", "event_id", ev.ID, "event_type", ev.Type, "outcome", outcome)
	return true
}

type consumerMetrics struct {
	outcomes      *prometheus.CounterVec
	receiveErrors prometheus.Counter
	deleteErrors  prometheus.Counter
}

func newConsumerMetrics(reg prometheus.Registerer) *consumerMetrics {
	m := &consumerMetrics{
		outcomes: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "dangubi_sync_user_events_total",
			Help: "User events by outcome: processed, link_failed, duplicate, retry, malformed.",
		}, []string{"outcome"}),
		receiveErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dangubi_sync_user_events_receive_errors_total",
			Help: "Failed SQS ReceiveMessage calls.",
		}),
		deleteErrors: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "dangubi_sync_user_events_delete_errors_total",
			Help: "Failed SQS DeleteMessage calls after a committed event.",
		}),
	}
	reg.MustRegister(m.outcomes, m.receiveErrors, m.deleteErrors)
	return m
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}
