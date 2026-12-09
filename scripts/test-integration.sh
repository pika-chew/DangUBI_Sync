#!/usr/bin/env bash
# PostgreSQL과 DynamoDB Local 컨테이너를 띄우고 통합 테스트(-tags integration)를 실행한 뒤 컨테이너를 지운다.
# PostgreSQL은 운영과 같은 메이저 버전(GitOps postgresql-cluster.yaml의 18)을 쓴다.
#
# 사용: scripts/test-integration.sh [go test 추가 인자...]
#   예: scripts/test-integration.sh -run TestNewPool ./internal/postgres/...
#   반복 실행: COUNT=10 scripts/test-integration.sh -run TestFailure ./internal/publish/...
set -euo pipefail

PG_IMAGE="${PG_IMAGE:-postgres:18-alpine}"
DDB_IMAGE="${DDB_IMAGE:-amazon/dynamodb-local:3.3.2}"
PG_NAME="dangubi-sync-it-pg-$$"
DDB_NAME="dangubi-sync-it-ddb-$$"
PASSWORD="it-$(openssl rand -hex 8)"

cleanup() { docker rm -f "$PG_NAME" "$DDB_NAME" > /dev/null 2>&1 || true; }
trap cleanup EXIT

docker run -d --name "$PG_NAME" -e POSTGRES_PASSWORD="$PASSWORD" -p 127.0.0.1::5432 "$PG_IMAGE" > /dev/null
docker run -d --name "$DDB_NAME" -p 127.0.0.1::8000 "$DDB_IMAGE" > /dev/null
PG_PORT="$(docker port "$PG_NAME" 5432/tcp | head -n1 | sed 's/.*://')"
DDB_PORT="$(docker port "$DDB_NAME" 8000/tcp | head -n1 | sed 's/.*://')"

for _ in $(seq 1 60); do
  if docker exec "$PG_NAME" pg_isready -U postgres -h 127.0.0.1 > /dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
docker exec "$PG_NAME" pg_isready -U postgres -h 127.0.0.1 > /dev/null

# DynamoDB Local은 준비되면 인증 없는 요청에 HTTP 400을 돌려준다.
for _ in $(seq 1 60); do
  code="$(curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:${DDB_PORT}" || true)"
  if [[ "$code" == "400" ]]; then
    break
  fi
  sleep 0.5
done

export SYNC_TEST_DATABASE_URL="postgres://postgres:${PASSWORD}@127.0.0.1:${PG_PORT}/postgres?sslmode=disable"
export SYNC_TEST_DYNAMODB_ENDPOINT="http://127.0.0.1:${DDB_PORT}"

if [[ $# -eq 0 ]]; then
  set -- ./...
fi
go test -tags integration -race -count="${COUNT:-1}" "$@"
