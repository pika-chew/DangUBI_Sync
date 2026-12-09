package querymodel

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"golang.org/x/sync/errgroup"
)

const (
	// batchSize는 BatchWriteItem 한 번에 담을 수 있는 최대 항목 수다.
	batchSize = 25
	// batchConcurrency는 동시에 보내는 BatchWriteItem 요청 수다.
	batchConcurrency = 4
	// unprocessedAttempts는 DynamoDB가 처리하지 못하고 돌려준 항목을 다시 보내는 최대 횟수다.
	unprocessedAttempts = 8
	unprocessedBackoff  = 50 * time.Millisecond
	maxUnprocessedWait  = 2 * time.Second
)

// DynamoAPI는 Writer가 쓰는 DynamoDB 호출이다. *dynamodb.Client가 만족한다.
type DynamoAPI interface {
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
	BatchWriteItem(ctx context.Context, in *dynamodb.BatchWriteItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.BatchWriteItemOutput, error)
}

// Writer는 조회 항목을 저장한다. 같은 항목을 다시 써도 결과가 같다(멱등).
//   - 연결: 저장된 version보다 클 때만 덮어쓴다(조건부 쓰기).
//   - 최신 점수: 저장된 reportId보다 클 때만 덮어써 오래된 리포트가 새 점수를 덮지 못하게 한다(조건부 쓰기).
//   - 리포트 이력·개별 이벤트: 25개씩 묶어(BatchWriteItem) DB 값으로 덮어쓴다. 키마다 값이 DB 행 하나로
//     정해지므로 다시 써도 결과가 같다. 기록이 많은 차량의 첫 연결 채우기가 처리 시간 안에 끝나게 하려고 묶어 쓴다.
//
// 조건부 쓰기에서 조건이 맞지 않아 쓰지 않은 경우는 이미 같거나 더 새 값이 있다는 뜻이므로 성공으로 본다.
type Writer struct {
	api   DynamoAPI
	table string
	// retryWait는 처리되지 못한 항목을 다시 보내기 전 첫 대기 시간이다(테스트에서 줄인다).
	retryWait time.Duration
}

// NewWriter는 Writer를 만든다.
func NewWriter(api DynamoAPI, table string) *Writer {
	return &Writer{api: api, table: table, retryWait: unprocessedBackoff}
}

// PutLink는 연결 항목을 쓴다.
func (w *Writer) PutLink(ctx context.Context, item LinkItem) error {
	return w.put(ctx, item, "attribute_not_exists(pk) OR #version < :version",
		map[string]string{"#version": "version"},
		map[string]types.AttributeValue{":version": number(item.Version)})
}

// PutLatestScore는 최신 점수 항목을 쓴다.
func (w *Writer) PutLatestScore(ctx context.Context, item LatestScoreItem) error {
	return w.put(ctx, item, "attribute_not_exists(pk) OR reportId < :reportId",
		nil, map[string]types.AttributeValue{":reportId": number(item.ReportID)})
}

// PutReports는 리포트 이력 항목을 묶어 쓴다.
func (w *Writer) PutReports(ctx context.Context, items []ReportItem) error {
	return batchPut(ctx, w, items)
}

// PutEvents는 개별 이벤트 항목을 묶어 쓴다.
func (w *Writer) PutEvents(ctx context.Context, items []EventItem) error {
	return batchPut(ctx, w, items)
}

// batchPut은 items를 25개씩 나눠 동시에 몇 묶음씩 쓴다. 한 묶음 안의 키는 서로 달라야 한다.
func batchPut[T any](ctx context.Context, w *Writer, items []T) error {
	if len(items) == 0 {
		return nil
	}
	reqs := make([]types.WriteRequest, len(items))
	for i, item := range items {
		av, err := attributevalue.MarshalMap(item)
		if err != nil {
			return fmt.Errorf("marshal item: %w", err)
		}
		reqs[i] = types.WriteRequest{PutRequest: &types.PutRequest{Item: av}}
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(batchConcurrency)
	for start := 0; start < len(reqs); start += batchSize {
		chunk := reqs[start:min(start+batchSize, len(reqs))]
		g.Go(func() error { return w.writeBatch(gctx, chunk) })
	}
	return g.Wait()
}

// writeBatch는 한 묶음을 쓰고, DynamoDB가 처리하지 못하고 돌려준 항목(처리량 초과 등)은 잠시 뒤 다시 보낸다.
func (w *Writer) writeBatch(ctx context.Context, reqs []types.WriteRequest) error {
	wait := w.retryWait
	for attempt := 1; ; attempt++ {
		out, err := w.api.BatchWriteItem(ctx, &dynamodb.BatchWriteItemInput{
			RequestItems: map[string][]types.WriteRequest{w.table: reqs},
		})
		if err != nil {
			return fmt.Errorf("dynamodb batch write: %w", err)
		}
		reqs = out.UnprocessedItems[w.table]
		if len(reqs) == 0 {
			return nil
		}
		if attempt >= unprocessedAttempts {
			return fmt.Errorf("dynamodb batch write: %d item(s) still unprocessed after %d attempts", len(reqs), attempt)
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return ctx.Err()
		case <-t.C:
		}
		wait = min(wait*2, maxUnprocessedWait)
	}
}

func (w *Writer) put(ctx context.Context, item any, condition string, names map[string]string, values map[string]types.AttributeValue) error {
	av, err := attributevalue.MarshalMap(item)
	if err != nil {
		return fmt.Errorf("marshal item: %w", err)
	}
	in := &dynamodb.PutItemInput{
		TableName:           aws.String(w.table),
		Item:                av,
		ConditionExpression: aws.String(condition),
	}
	if len(names) > 0 {
		in.ExpressionAttributeNames = names
	}
	if len(values) > 0 {
		in.ExpressionAttributeValues = values
	}
	_, err = w.api.PutItem(ctx, in)
	var ccf *types.ConditionalCheckFailedException
	if errors.As(err, &ccf) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("dynamodb put: %w", err)
	}
	return nil
}

func number(n int64) types.AttributeValue {
	return &types.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}
