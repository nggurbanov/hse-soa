.PHONY: generate generate-protoc generate-buf test build vet up down logs demo clean

PROTO_DIR := proto
GEN_DIR := gen
TOOLS_DIR := $(CURDIR)/.tools
TOOLS_BIN := $(TOOLS_DIR)/bin
PROTOC_DIR := $(TOOLS_DIR)/protoc

PROTOC_VERSION := 29.3
PROTOC_GEN_GO_VERSION := v1.36.6
PROTOC_GEN_GO_GRPC_VERSION := v1.5.1
BUF_VERSION := v1.50.0

PROTOC_BIN := $(shell if [ -x "$(PROTOC_DIR)/bin/protoc" ]; then echo "$(PROTOC_DIR)/bin/protoc"; elif command -v protoc >/dev/null 2>&1; then command -v protoc; fi)

## Install protoc-gen-go and protoc-gen-go-grpc locally into .tools/bin
$(TOOLS_BIN)/protoc-gen-go:
	@mkdir -p $(TOOLS_BIN)
	GOBIN=$(TOOLS_BIN) go install google.golang.org/protobuf/cmd/protoc-gen-go@$(PROTOC_GEN_GO_VERSION)

$(TOOLS_BIN)/protoc-gen-go-grpc:
	@mkdir -p $(TOOLS_BIN)
	GOBIN=$(TOOLS_BIN) go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@$(PROTOC_GEN_GO_GRPC_VERSION)

## Download prebuilt protoc into .tools/protoc if neither system protoc nor local protoc exists
$(PROTOC_DIR)/bin/protoc:
	@mkdir -p $(PROTOC_DIR)
	@OS=$$(uname -s); ARCH=$$(uname -m); \
	case "$$OS/$$ARCH" in \
		Darwin/arm64) PKG="protoc-$(PROTOC_VERSION)-osx-aarch_64.zip" ;; \
		Darwin/x86_64) PKG="protoc-$(PROTOC_VERSION)-osx-x86_64.zip" ;; \
		Linux/aarch64|Linux/arm64) PKG="protoc-$(PROTOC_VERSION)-linux-aarch_64.zip" ;; \
		Linux/x86_64) PKG="protoc-$(PROTOC_VERSION)-linux-x86_64.zip" ;; \
		*) echo "Unsupported platform $$OS/$$ARCH — install protoc manually"; exit 1 ;; \
	esac; \
	echo "Downloading $$PKG..."; \
	curl -fsSL "https://github.com/protocolbuffers/protobuf/releases/download/v$(PROTOC_VERSION)/$$PKG" -o "$(PROTOC_DIR)/protoc.zip"; \
	unzip -qo "$(PROTOC_DIR)/protoc.zip" -d "$(PROTOC_DIR)"; \
	rm -f "$(PROTOC_DIR)/protoc.zip"

## Generate Go protobuf and gRPC stubs via protoc
generate: generate-protoc

generate-protoc: $(TOOLS_BIN)/protoc-gen-go $(TOOLS_BIN)/protoc-gen-go-grpc
	@PROTOC="$(PROTOC_BIN)"; \
	if [ -z "$$PROTOC" ]; then \
		$(MAKE) $(PROTOC_DIR)/bin/protoc; \
		PROTOC="$(PROTOC_DIR)/bin/protoc"; \
	fi; \
	INCLUDE_FLAGS="-I $(PROTO_DIR)"; \
	if [ -d "$(PROTOC_DIR)/include" ]; then \
		INCLUDE_FLAGS="$$INCLUDE_FLAGS -I $(PROTOC_DIR)/include"; \
	fi; \
	mkdir -p $(GEN_DIR); \
	PATH="$(TOOLS_BIN):$$PATH" "$$PROTOC" \
		$$INCLUDE_FLAGS \
		--go_out=$(GEN_DIR) --go_opt=paths=source_relative \
		--go-grpc_out=$(GEN_DIR) --go-grpc_opt=paths=source_relative \
		$(PROTO_DIR)/flight/v1/flight.proto

## Optional buf codegen target (requires buf in PATH)
generate-buf: $(TOOLS_BIN)/protoc-gen-go $(TOOLS_BIN)/protoc-gen-go-grpc
	@mkdir -p $(GEN_DIR)
	PATH="$(TOOLS_BIN):$$PATH" buf generate

vet:
	go vet ./...

test:
	go test -v -race ./...

build:
	go build ./...

up:
	docker compose up --build -d

down:
	docker compose down -v

logs:
	docker compose logs -f booking-service flight-service redis-sentinel

demo:
	./scripts/e2e_demo.sh

clean:
	rm -rf $(TOOLS_DIR) bin/
