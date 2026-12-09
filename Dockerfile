# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS build
WORKDIR /src

RUN apk add --no-cache ca-certificates

COPY go.mod go.sum ./
RUN go mod download

COPY cmd ./cmd
COPY internal ./internal
RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/dangubi-sync ./cmd/sync

FROM scratch
# AWS·Vault와 HTTPS로 통신하므로 루트 인증서가 필요하다.
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/dangubi-sync /dangubi-sync

USER 65532:65532
EXPOSE 8080
ENTRYPOINT ["/dangubi-sync"]
