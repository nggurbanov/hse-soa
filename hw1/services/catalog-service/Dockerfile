# syntax=docker/dockerfile:1

FROM golang:1.26-alpine AS builder

WORKDIR /src

COPY go.mod ./
COPY main.go ./

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/catalog-service .

FROM alpine:3.21

RUN adduser -D -u 10001 appuser

WORKDIR /app
COPY --from=builder /out/catalog-service /app/catalog-service

ENV PORT=8081
EXPOSE 8081

USER appuser

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
  CMD wget -qO- "http://127.0.0.1:${PORT}/health" >/dev/null || exit 1

ENTRYPOINT ["/app/catalog-service"]
