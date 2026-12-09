// Package ddbtest는 DynamoDB Local 통합 테스트용 도우미다.
//
// SYNC_TEST_DYNAMODB_ENDPOINT가 가리키는 DynamoDB Local에 테스트마다 운영과 같은 키 구조(pk·sk 문자열)의
// 새 테이블을 만들고, 테스트가 끝나면 지운다. 로컬은 scripts/test-integration.sh, CI는 Jenkinsfile이 값을 채운다.
package ddbtest

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"os"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/dynamodb/attributevalue"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
)

// EnvEndpoint는 DynamoDB Local 주소다. 테스트 전용이다.
const EnvEndpoint = "SYNC_TEST_DYNAMODB_ENDPOINT"

// Client는 DynamoDB Local 클라이언트를 만든다. 값이 없으면 테스트를 실패시킨다(조용히 건너뛰지 않는다).
func Client(t testing.TB) *dynamodb.Client {
	t.Helper()
	endpoint := os.Getenv(EnvEndpoint)
	if endpoint == "" {
		t.Fatalf("%s is not set; run scripts/test-integration.sh", EnvEndpoint)
	}
	cfg := aws.Config{
		Region:      "ap-northeast-2",
		Credentials: credentials.NewStaticCredentialsProvider("local", "local", ""),
	}
	return dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoint) })
}

// NewTable은 pk·sk 키의 새 테이블을 만들고 클라이언트와 이름을 돌려준다.
func NewTable(t testing.TB) (*dynamodb.Client, string) {
	t.Helper()
	c := Client(t)
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	name := "sync-test-" + hex.EncodeToString(b)

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_, err := c.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName:   aws.String(name),
		BillingMode: types.BillingModePayPerRequest,
		AttributeDefinitions: []types.AttributeDefinition{
			{AttributeName: aws.String("pk"), AttributeType: types.ScalarAttributeTypeS},
			{AttributeName: aws.String("sk"), AttributeType: types.ScalarAttributeTypeS},
		},
		KeySchema: []types.KeySchemaElement{
			{AttributeName: aws.String("pk"), KeyType: types.KeyTypeHash},
			{AttributeName: aws.String("sk"), KeyType: types.KeyTypeRange},
		},
	})
	if err != nil {
		t.Fatalf("create table: %v", err)
	}
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_, _ = c.DeleteTable(ctx, &dynamodb.DeleteTableInput{TableName: aws.String(name)})
	})
	return c, name
}

// Get은 항목 하나를 읽어 out에 풀어 넣는다. 없으면 false다.
func Get(t testing.TB, c *dynamodb.Client, table, pk, sk string, out any) bool {
	t.Helper()
	res, err := c.GetItem(context.Background(), &dynamodb.GetItemInput{
		TableName:      aws.String(table),
		ConsistentRead: aws.Bool(true),
		Key: map[string]types.AttributeValue{
			"pk": &types.AttributeValueMemberS{Value: pk},
			"sk": &types.AttributeValueMemberS{Value: sk},
		},
	})
	if err != nil {
		t.Fatalf("get item: %v", err)
	}
	if res.Item == nil {
		return false
	}
	if out != nil {
		if err := attributevalue.UnmarshalMap(res.Item, out); err != nil {
			t.Fatalf("unmarshal item: %v", err)
		}
	}
	return true
}

// Items는 테이블의 모든 항목을 원래 형식(AttributeValue)으로 돌려준다.
func Items(t testing.TB, c *dynamodb.Client, table string) []map[string]types.AttributeValue {
	t.Helper()
	var out []map[string]types.AttributeValue
	p := dynamodb.NewScanPaginator(c, &dynamodb.ScanInput{TableName: aws.String(table), ConsistentRead: aws.Bool(true)})
	for p.HasMorePages() {
		page, err := p.NextPage(context.Background())
		if err != nil {
			t.Fatalf("scan: %v", err)
		}
		out = append(out, page.Items...)
	}
	return out
}
