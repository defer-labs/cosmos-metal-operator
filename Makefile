LOCALBIN ?= $(shell pwd)/bin
CONTROLLER_GEN ?= $(LOCALBIN)/controller-gen

.PHONY: generate manifests build test

## Generate DeepCopy methods for API types.
generate:
	$(CONTROLLER_GEN) object paths="./api/..."

## Generate CRD and RBAC YAML manifests.
manifests:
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
	go test -v ./...
