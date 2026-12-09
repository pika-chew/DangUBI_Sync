// Package awsclient는 Sync가 쓰는 AWS SDK 클라이언트를 만든다.
//
// 자격 증명은 Vault에서 주입한 정적 액세스 키만 쓴다. SDK 기본 체인(공유 프로필, IMDS 등)을 쓰지 않아
// 프라이빗 VM의 다른 자격 증명이 섞이지 않게 한다. AWS와의 통신은 아웃바운드 HTTPS(SigV4)뿐이다.
package awsclient

import (
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/cloudwatch"
	"github.com/aws/aws-sdk-go-v2/service/cognitoidentityprovider"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"

	"github.com/pika-chew/DangUBI_Sync/internal/config"
)

// Config는 공통 AWS 설정을 만든다.
func Config(cfg config.AWS) aws.Config {
	return aws.Config{
		Region: cfg.Region,
		Credentials: aws.NewCredentialsCache(credentials.NewStaticCredentialsProvider(
			cfg.AccessKeyID, cfg.SecretAccessKey.Reveal(), "")),
	}
}

// SQS는 SQS 클라이언트를 만든다. 이 시점에는 AWS에 접속하지 않는다.
func SQS(cfg config.AWS) *sqs.Client {
	return sqs.NewFromConfig(Config(cfg), func(o *sqs.Options) {
		if cfg.SQSEndpoint != "" {
			o.BaseEndpoint = aws.String(cfg.SQSEndpoint)
		}
	})
}

// DynamoDB는 DynamoDB 클라이언트를 만든다. 이 시점에는 AWS에 접속하지 않는다.
func DynamoDB(cfg config.AWS) *dynamodb.Client {
	return dynamodb.NewFromConfig(Config(cfg), func(o *dynamodb.Options) {
		if cfg.DynamoDBEndpoint != "" {
			o.BaseEndpoint = aws.String(cfg.DynamoDBEndpoint)
		}
	})
}

// CloudWatch는 CloudWatch 클라이언트를 만든다. 이 시점에는 AWS에 접속하지 않는다.
func CloudWatch(cfg config.AWS) *cloudwatch.Client {
	return cloudwatch.NewFromConfig(Config(cfg), func(o *cloudwatch.Options) {
		if cfg.CloudWatchEndpoint != "" {
			o.BaseEndpoint = aws.String(cfg.CloudWatchEndpoint)
		}
	})
}

// Cognito는 Cognito 사용자 풀 클라이언트를 만든다. 이 시점에는 AWS에 접속하지 않는다.
func Cognito(cfg config.AWS) *cognitoidentityprovider.Client {
	return cognitoidentityprovider.NewFromConfig(Config(cfg))
}
