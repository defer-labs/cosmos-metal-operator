LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN_VERSION ?= v0.23.0
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen-$(CONTROLLER_GEN_VERSION)
LDFLAGS ?= -s -w

.PHONY: controller-gen generate manifests vet modernize lint fmt check-deps test check build

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Install exact pinned controller-gen version into ./bin if missing or mismatched.
controller-gen: $(LOCALBIN)
	@if [ ! -x "$(CONTROLLER_GEN)" ] || ! "$(CONTROLLER_GEN)" --version 2>/dev/null | grep -Fq "Version: $(CONTROLLER_GEN_VERSION)"; then \
		tmpdir="$$(mktemp -d)"; \
		GOFLAGS="" GOBIN="$$tmpdir" go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION) && \
		mv "$$tmpdir/controller-gen" "$(CONTROLLER_GEN)"; \
		rm -rf "$$tmpdir"; \
	fi

## Generate DeepCopy methods for API types.
generate: controller-gen
	$(CONTROLLER_GEN) object paths="./api/..."

## Generate CRD and RBAC YAML manifests.
manifests: controller-gen
	$(CONTROLLER_GEN) crd rbac:roleName=manager-role \
		paths="./api/...;./internal/controller/..." \
		output:crd:artifacts:config=config/crd/bases \
		output:rbac:artifacts:config=config/rbac

## Run go vet on all packages.
vet: generate
	CGO_ENABLED=0 go vet ./...

## Check for modern Go idioms via go fix.
modernize: generate
	CGO_ENABLED=0 go fix -diff ./...

## Run golangci-lint (includes gofumpt check).
lint: generate
	golangci-lint run ./...

## Format Go files with golangci-lint fmt (gofumpt).
fmt:
	golangci-lint fmt ./...

## Verify cmd/manager and cmd/node-agent do not transitively link forbidden dependencies.
MANAGER_PKG ?= ./cmd/manager
NODE_AGENT_PKG ?= ./cmd/node-agent
check-deps: generate
	@set -eu; \
	deps="$$(CGO_ENABLED=0 go list -deps $(MANAGER_PKG))"; \
	bad="$$(printf '%s\n' "$$deps" | grep -E 'github\.com/cockroachdb/pebble|github\.com/syndtr/goleveldb|github\.com/cosmos/cosmos-db|internal/cosmosdb' || true)"; \
	if [ -n "$$bad" ]; then \
		echo "ERROR: $(MANAGER_PKG) transitively depends on forbidden DB packages:"; \
		echo "$$bad"; \
		exit 1; \
	fi; \
	agent_deps="$$(CGO_ENABLED=0 go list -deps $(NODE_AGENT_PKG))"; \
	agent_bad="$$(printf '%s\n' "$$agent_deps" | grep -E 'github\.com/cockroachdb/pebble|github\.com/syndtr/goleveldb|github\.com/cosmos/cosmos-db|internal/cosmosdb|sigs\.k8s\.io/controller-runtime|k8s\.io/client-go' || true)"; \
	if [ -n "$$agent_bad" ]; then \
		echo "ERROR: $(NODE_AGENT_PKG) transitively depends on forbidden packages:"; \
		echo "$$agent_bad"; \
		exit 1; \
	fi

## Run unit tests with the race detector.
test: generate manifests
	CGO_ENABLED=1 go test -race -count=1 ./...

## Run all static checks and tests.
check: vet modernize lint check-deps test

## Build pure-Go (CGO_ENABLED=0) binaries.
build: generate
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(LOCALBIN)/manager ./cmd/manager
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(LOCALBIN)/node-agent ./cmd/node-agent
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(LOCALBIN)/phase0-probe ./cmd/phase0-probe
