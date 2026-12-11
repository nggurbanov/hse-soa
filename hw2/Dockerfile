# syntax=docker/dockerfile:1

FROM golang:1.24-alpine AS builder

WORKDIR /src

# Install oapi-codegen in a cached layer before copying application source.
ARG OAPI_CODEGEN_VERSION=v2.4.1
RUN go install github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@${OAPI_CODEGEN_VERSION}

COPY go.mod go.sum ./
RUN go mod download

COPY api ./api
COPY cmd ./cmd
COPY internal ./internal

# Generate OpenAPI server interface and DTOs during the build stage.
RUN rm -rf internal/generated && mkdir -p internal/generated && \
    oapi-codegen -config api/openapi/oapi-codegen.yaml api/openapi/marketplace.yaml

RUN CGO_ENABLED=0 GOOS=linux go build -trimpath -ldflags="-s -w" -o /out/marketplace ./cmd/server

FROM alpine:3.21 AS runtime

RUN apk add --no-cache ca-certificates tzdata && \
    adduser -D -u 10001 appuser

WORKDIR /app
COPY --from=builder /out/marketplace /usr/local/bin/marketplace

USER appuser

EXPOSE 8082

HEALTHCHECK --interval=10s --timeout=3s --start-period=5s --retries=3 \
    CMD wget -qO- http://127.0.0.1:8082/health || exit 1

ENTRYPOINT ["/usr/local/bin/marketplace"]
