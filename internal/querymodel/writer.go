package querymodel

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// DynamoAPI는 Writer가 쓰는 DynamoDB 호출이다. *dynamodb.Client가 만족한다.
type DynamoAPI interface {
	PutItem(ctx context.Context, in *dynamodb.PutItemInput, opts ...func(*dynamodb.Options)) (*dynamodb.PutItemOutput, error)
}

// Writer는 조회 항목을 조건부 쓰기로 저장한다. 같은 항목을 다시 써도 결과가 같다(멱등).
//   - 연결: 저장된 version보다 클 때만 덮어쓴다.
//   - 최신 점수: 저장된 reportId보다 클 때만 덮어써 오래된 리포트가 새 점수를 덮지 못하게 한다.
//   - 리포트 이력·개별 이벤트: 같은 키가 없을 때만 쓴다.
//
// 조건이 맞지 않아 쓰지 않은 경우는 이미 같거나 더 새 값이 있다는 뜻이므로 성공으로 본다.
type Writer struct {
	api   DynamoAPI
	table string
}

// NewWriter는 Writer를 만든다.
func NewWriter(api DynamoAPI, table string) *Writer {
	return &Writer{api: api, table: table}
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

// PutReport는 리포트 이력 항목을 쓴다.
func (w *Writer) PutReport(ctx context.Context, item ReportItem) error {
	return w.put(ctx, item, "attribute_not_exists(pk)", nil, nil)
}

// PutEvent는 개별 이벤트 항목을 쓴다.
func (w *Writer) PutEvent(ctx context.Context, item EventItem) error {
	return w.put(ctx, item, "attribute_not_exists(pk)", nil, nil)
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
