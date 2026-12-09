#!/usr/bin/env bash
# PostgreSQL 컨테이너를 띄우고 통합 테스트(-tags integration)를 실행한 뒤 컨테이너를 지운다.
# 운영과 같은 PostgreSQL 메이저 버전(GitOps postgresql-cluster.yaml의 18)을 쓴다.
#
# 사용: scripts/test-integration.sh [go test 추가 인자...]
#   예: scripts/test-integration.sh -run TestNewPool ./internal/postgres/...
set -euo pipefail

IMAGE="${PG_IMAGE:-postgres:18-alpine}"
NAME="dangubi-sync-it-$$"
PASSWORD="it-$(openssl rand -hex 8)"

cleanup() { docker rm -f "$NAME" > /dev/null 2>&1 || true; }
trap cleanup EXIT

docker run -d --name "$NAME" -e POSTGRES_PASSWORD="$PASSWORD" -p 127.0.0.1::5432 "$IMAGE" > /dev/null
PORT="$(docker port "$NAME" 5432/tcp | head -n1 | sed 's/.*://')"

for _ in $(seq 1 60); do
  if docker exec "$NAME" pg_isready -U postgres -h 127.0.0.1 > /dev/null 2>&1; then
    break
  fi
  sleep 0.5
done
docker exec "$NAME" pg_isready -U postgres -h 127.0.0.1 > /dev/null

export SYNC_TEST_DATABASE_URL="postgres://postgres:${PASSWORD}@127.0.0.1:${PORT}/postgres?sslmode=disable"

if [[ $# -eq 0 ]]; then
  set -- ./...
fi
go test -tags integration -race -count=1 "$@"
