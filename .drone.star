go_image = "golang:1.27.5"
lint_image = "golangci/golangci-lint:v2.15.0"

def main(ctx):
    return [
        pipeline_check(ctx),
    ]

def pipeline_check(ctx):
    return {
        "kind": "pipeline",
        "type": "docker",
        "name": "check",
        "trigger": {
            "event": ["push", "pull_request", "tag"],
        },
        "volumes": [
            {"name": "gocache", "temp": {}},
        ],
        "steps": [
            step_deps(),
            step_codegen(),
            step_vet(),
            step_lint(),
            step_test(),
            step_build(),
        ],
    }

def go_env():
    return {
        "GOPATH": "/go-cache/gopath",
        "GOCACHE": "/go-cache/build",
        "GOFLAGS": "-mod=readonly",
        "GOTOOLCHAIN": "local",
    }

def cache_mount():
    return [{"name": "gocache", "path": "/go-cache"}]

def go_step(name, image, commands, depends_on):
    return {
        "name": name,
        "image": image,
        "environment": go_env(),
        "volumes": cache_mount(),
        "commands": commands,
        "depends_on": depends_on,
    }

# Run tests as an unprivileged user so read-only directory permission tests (0555/0444)
# enforce POSIX permissions instead of being bypassed by UID 0.
def nonroot_commands(cmd):
    return [
        "id -u ci >/dev/null 2>&1 || useradd -M -d /tmp/ci/home -u 10001 -s /bin/sh ci",
        "mkdir -p /tmp/ci/home /tmp/ci/gocache",
        "printf '[safe]\\n\\tdirectory = %s\\n' \"$(pwd)\" > /tmp/ci/home/.gitconfig",
        "chown -R 10001:10001 /tmp/ci",
        "setpriv --reuid=10001 --regid=10001 --clear-groups env HOME=/tmp/ci/home TMPDIR=/tmp GOCACHE=/tmp/ci/gocache " + cmd,
    ]

def step_deps():
    return go_step("deps", go_image, [
        "go mod download",
        "go mod verify",
        "make controller-gen",
        "chmod -R a+rX /go-cache/gopath bin",
    ], [])

# Regenerates DeepCopy, CRDs, and RBAC once sequentially before parallel steps,
# and fails if committed generated files are out of date.
def step_codegen():
    return go_step("codegen", go_image, [
        "make generate manifests check-deps",
        "git diff --exit-code -- api/ config/",
        "untracked=$(git ls-files --others --exclude-standard -- api/ config/); if [ -n \"$untracked\" ]; then echo \"uncommitted generated files:\"; echo \"$untracked\"; exit 1; fi",
    ], ["deps"])

def step_vet():
    return go_step("vet", go_image, [
        "CGO_ENABLED=0 go vet ./...",
        "CGO_ENABLED=0 go fix -diff ./...",
    ], ["codegen"])

def step_lint():
    return go_step("lint", lint_image, [
        "golangci-lint config verify",
        "golangci-lint fmt --diff ./...",
        "golangci-lint run ./...",
    ], ["codegen"])

# The race detector requires cgo; shipped binaries stay CGO_ENABLED=0.
def step_test():
    return go_step("test", go_image, nonroot_commands("CGO_ENABLED=1 go test -race -count=1 ./..."), ["codegen"])

# Static CGO_ENABLED=0 builds; builds twice and compares hashes to verify reproducibility.
def step_build():
    return go_step("build", go_image, [
        "CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o bin/manager ./cmd/manager",
        "CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o bin/node-agent ./cmd/node-agent",
        "CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o bin/phase0-probe ./cmd/phase0-probe",
        "sha256sum bin/manager bin/node-agent bin/phase0-probe > /tmp/first.sha256",
        "rm -f bin/manager bin/node-agent bin/phase0-probe",
        "CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o bin/manager ./cmd/manager",
        "CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o bin/node-agent ./cmd/node-agent",
        "CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o bin/phase0-probe ./cmd/phase0-probe",
        "sha256sum -c /tmp/first.sha256",
    ], ["vet", "lint", "test"])
