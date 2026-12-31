LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN_VERSION ?= v0.23.0
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen-$(CONTROLLER_GEN_VERSION)
ENVTEST_VERSION ?= v0.0.0-20261123162629-03342ca942bc
ENVTEST ?= $(LOCALBIN)/setup-envtest-$(ENVTEST_VERSION)
ENVTEST_K8S_VERSION ?= 1.35.0
LDFLAGS ?= -s -w

.PHONY: controller-gen setup-envtest generate manifests vet modernize lint fmt check-deps test test-envtest check build

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Install exact pinned controller-gen version into ./bin if missing or mismatched.
controller-gen: $(LOCALBIN)
	@set -eu; \
	if [ ! -x "$(CONTROLLER_GEN)" ] || ! "$(CONTROLLER_GEN)" --version 2>/dev/null | grep -Fq "Version: $(CONTROLLER_GEN_VERSION)"; then \
		tmpdir="$$(mktemp -d)"; \
		trap 'rm -rf "$$tmpdir"' EXIT; \
		GOFLAGS="" GOBIN="$$tmpdir" go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION); \
		mv "$$tmpdir/controller-gen" "$(CONTROLLER_GEN)"; \
	fi

## Install exact pinned setup-envtest binary into ./bin if missing.
setup-envtest: $(LOCALBIN)
	@set -eu; \
	if [ ! -x "$(ENVTEST)" ]; then \
		tmpdir="$$(mktemp -d)"; \
		trap 'rm -rf "$$tmpdir"' EXIT; \
		GOFLAGS="" GOBIN="$$tmpdir" go install sigs.k8s.io/controller-runtime/tools/setup-envtest@$(ENVTEST_VERSION); \
		mv "$$tmpdir/setup-envtest" "$(ENVTEST)"; \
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

## Run envtest CRD/CEL/SSA/RBAC integration tests against a real kube-apiserver.
test-envtest: generate manifests setup-envtest
	@set -eu; \
	assets="$$("$(ENVTEST)" use $(ENVTEST_K8S_VERSION) --bin-dir "$(LOCALBIN)/k8s" -p path)"; \
	ENVTEST_REQUIRED=1 KUBEBUILDER_ASSETS="$$assets" CGO_ENABLED=1 go test -race -count=1 -v ./internal/controller/... -run TestEnvtest

## Run all static checks and tests.
check: vet modernize lint check-deps test

## Build pure-Go (CGO_ENABLED=0) binaries.
build: generate
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(LOCALBIN)/manager ./cmd/manager
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(LOCALBIN)/node-agent ./cmd/node-agent
	CGO_ENABLED=0 go build -trimpath -ldflags "$(LDFLAGS)" -o $(LOCALBIN)/phase0-probe ./cmd/phase0-probe
