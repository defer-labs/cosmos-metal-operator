LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN_VERSION ?= v0.23.0
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen-$(CONTROLLER_GEN_VERSION)

.PHONY: controller-gen generate manifests build test

$(LOCALBIN):
	mkdir -p $(LOCALBIN)

## Install exact pinned controller-gen version into ./bin if missing or mismatched.
controller-gen: $(LOCALBIN)
	@if [ ! -x "$(CONTROLLER_GEN)" ] || ! "$(CONTROLLER_GEN)" --version 2>/dev/null | grep -Fq "Version: $(CONTROLLER_GEN_VERSION)"; then \
		tmpdir="$$(mktemp -d)"; \
		GOBIN="$$tmpdir" go install sigs.k8s.io/controller-tools/cmd/controller-gen@$(CONTROLLER_GEN_VERSION) && \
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

## Build pure-Go (CGO_ENABLED=0) binaries.
build: generate
	CGO_ENABLED=0 go build -o $(LOCALBIN)/manager ./cmd/manager
	CGO_ENABLED=0 go build -o $(LOCALBIN)/phase0-probe ./cmd/phase0-probe

## Run unit tests.
test: generate manifests
	go test -count=1 -v ./...
