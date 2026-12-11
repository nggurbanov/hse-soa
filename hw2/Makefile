.PHONY: generate build test vet up down clean

OAPI_CODEGEN_VERSION ?= v2.4.1

generate:
	@mkdir -p internal/generated
	go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@$(OAPI_CODEGEN_VERSION) \
		-config api/openapi/oapi-codegen.yaml \
		api/openapi/marketplace.yaml

build: generate
	go build -o bin/server ./cmd/server

test: generate
	go test -v -race ./...

vet: generate
	go vet ./...

up:
	docker compose up --build -d

down:
	docker compose down -v

clean:
	rm -rf internal/generated bin
