# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder

RUN apk add --no-cache protoc protobuf-dev

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

RUN go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6 && \
    go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

COPY proto ./proto
RUN mkdir -p gen && \
    protoc -I proto -I /usr/include \
      --go_out=gen --go_opt=paths=source_relative \
      --go-grpc_out=gen --go-grpc_opt=paths=source_relative \
      proto/flight/v1/flight.proto

COPY services/booking-service ./services/booking-service

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" \
    -o /out/booking-service ./services/booking-service/cmd/server

FROM alpine:3.21

RUN apk add --no-cache ca-certificates tzdata && \
    adduser -D -u 10001 appuser

COPY --from=builder /out/booking-service /usr/local/bin/booking-service

USER appuser
EXPOSE 8083

ENTRYPOINT ["/usr/local/bin/booking-service"]
