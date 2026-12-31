#!/usr/bin/env bash
set -euo pipefail

# Phase 1 end-to-end local smoke test (no public peers required):
#   1. Rebuilds bin/node-agent from current source unless NODE_AGENT_BIN is explicitly provided.
#   2. Generates a valid single-validator local genesis.json + priv_validator_key.json using Gaia.
#   3. Runs CosmosNodeReconciler against config/samples/cosmos_v1alpha1_cosmosnode.yaml (configured
#      with replicas=1, local chain ID, and loopback genesis URL + SHA-256) to emit the EXACT
#      reconciled ConfigMap overlays and Pod init/container commands (including --expected-hash).
#   4. Executes the exact reconciled startup order inside an isolated (--network none) container as
#      UID/GID 1025 on an empty /chain mount:
#        chain-init -> bootstrap -> config-merge -> node + healthcheck
#   5. Confirms Gaia stays running, commits blocks (>= 2), and GET /ready returns HTTP 200 ready=true.

GAIA_IMAGE="${GAIA_IMAGE:-ghcr.io/cosmos/gaia:v29.2.1}"
CHAIN_ID="${CHAIN_ID:-cosmos-smoke-1}"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

if [ -z "${NODE_AGENT_BIN:-}" ]; then
  NODE_AGENT_BIN="${REPO_ROOT}/bin/node-agent"
  echo "Building static node-agent binary from current source..."
  (cd "${REPO_ROOT}" && CGO_ENABLED=0 go build -trimpath -ldflags '-s -w' -o "${NODE_AGENT_BIN}" ./cmd/node-agent)
fi

WORK_DIR="$(mktemp -d)"
chmod 0755 "${WORK_DIR}"
CONTAINER_NAME="cosmos-smoke-$$"
cleanup() {
  docker rm -f "${CONTAINER_NAME}" >/dev/null 2>&1 || true
  docker run --rm --user 0:0 --entrypoint sh -v "${WORK_DIR}:/work" "${GAIA_IMAGE}" \
    -c 'rm -rf /work/* /work/.[!.]* /work/..?*' >/dev/null 2>&1 || true
  rmdir "${WORK_DIR}" >/dev/null 2>&1 || rm -rf "${WORK_DIR}" >/dev/null 2>&1 || true
}
trap cleanup EXIT

mkdir -p "${WORK_DIR}/seed" "${WORK_DIR}/home" "${WORK_DIR}/defaults" "${WORK_DIR}/www" "${WORK_DIR}/rendered"

# 1. Generate a valid single-validator genesis fixture (completely offline, no public peers).
docker run --rm --user 0:0 --entrypoint sh \
  -v "${WORK_DIR}:/work" \
  "${GAIA_IMAGE}" \
  -ec "chown -R 1025:1025 /work/seed /work/home /work/defaults /work/www"

GENESIS_SHA256="$(docker run --rm --user 1025:1025 --entrypoint sh \
  -v "${WORK_DIR}:/work" \
  "${GAIA_IMAGE}" \
  -ec "
    gaiad init smoke-0 --chain-id '${CHAIN_ID}' --home /work/seed --overwrite >/dev/null 2>&1
    gaiad keys add val --keyring-backend test --home /work/seed >/dev/null 2>&1
    VAL_ADDR=\$(gaiad keys show val -a --keyring-backend test --home /work/seed)
    gaiad genesis add-genesis-account \"\$VAL_ADDR\" 1000000000stake --home /work/seed >/dev/null 2>&1
    gaiad genesis gentx val 500000000stake --chain-id '${CHAIN_ID}' --keyring-backend test --home /work/seed >/dev/null 2>&1
    gaiad genesis collect-gentxs --home /work/seed >/dev/null 2>&1
    cp /work/seed/config/genesis.json /work/www/genesis.json
    sha256sum /work/www/genesis.json | awk '{print \$1}'
  ")"
echo "Prepared local single-validator genesis (sha256=${GENESIS_SHA256})"

# 2. Render the exact reconciled ConfigMap overlays and Pod commands from CosmosNodeReconciler.
(cd "${REPO_ROOT}" && CGO_ENABLED=0 go run ./hack/smoke/renderplan \
  --sample config/samples/cosmos_v1alpha1_cosmosnode.yaml \
  --out-dir "${WORK_DIR}/rendered" \
  --chain-id "${CHAIN_ID}" \
  --genesis-url http://127.0.0.1:18080/genesis.json \
  --genesis-sha256 "${GENESIS_SHA256}")

docker run --rm --user 0:0 --entrypoint sh \
  -v "${WORK_DIR}:/work" \
  "${GAIA_IMAGE}" \
  -ec "chmod -R a+rX /work/rendered"

# 3. Replay the exact reconciled Pod sequence (chain-init -> bootstrap -> config-merge -> node + healthcheck)
#    with the exact Pod mount paths (/chain, /tmp/chain-defaults, /etc/cosmos-overlays:ro) as UID/GID 1025.
docker run -d --name "${CONTAINER_NAME}" --user 1025:1025 --network none --entrypoint sh \
  -v "${WORK_DIR}/home:/chain" \
  -v "${WORK_DIR}/defaults:/tmp/chain-defaults" \
  -v "${WORK_DIR}/rendered/overlays:/etc/cosmos-overlays:ro" \
  -v "${WORK_DIR}/rendered/scripts:/scripts:ro" \
  -v "${WORK_DIR}/seed:/seed:ro" \
  -v "${WORK_DIR}/www:/www:ro" \
  -v "${NODE_AGENT_BIN}:/usr/local/bin/node-agent:ro" \
  "${GAIA_IMAGE}" \
  -ec '
    # Step 1: exact reconciled chain-init container command
    sh /scripts/run-chain-init.sh >/dev/null 2>&1

    # Test-only fixture wiring: install the validator key matching our local gentx so the
    # isolated single-node chain can produce blocks without public peers.
    cp /seed/config/priv_validator_key.json /chain/config/priv_validator_key.json

    # Step 2: serve genesis.json over loopback and run exact reconciled bootstrap command
    size=$(wc -c < /www/genesis.json)
    {
      printf "HTTP/1.1 200 OK\r\nContent-Length: %s\r\nConnection: close\r\n\r\n" "$size"
      cat /www/genesis.json
    } | nc -l -s 127.0.0.1 -p 18080 >/dev/null 2>&1 &
    HTTPD_PID=$!
    sleep 1
    sh /scripts/run-bootstrap.sh
    wait "$HTTPD_PID" 2>/dev/null || true

    # Step 3: exact reconciled config-merge command (verifying --expected-hash against /etc/cosmos-overlays)
    sh /scripts/run-config-merge.sh

    # Step 4: exact reconciled node and healthcheck container commands
    sh /scripts/run-node.sh >/chain/gaiad.log 2>&1 &
    GAIA_PID=$!
    sh /scripts/run-healthcheck.sh >/chain/sidecar.log 2>&1 &
    SIDECAR_PID=$!

    wait "$GAIA_PID"
  ' >/dev/null

# 4. Poll GET /ready until 200 OK and abci_last_block_height >= 2.
for _ in $(seq 1 30); do
  if resp="$(docker exec "${CONTAINER_NAME}" wget -qO- http://127.0.0.1:1251/ready 2>/dev/null)"; then
    echo "GET /ready -> ${resp}"
    if echo "${resp}" | grep -q '"ready":true'; then
      height="$(echo "${resp}" | sed -n 's/.*"abci_last_block_height":\([0-9]*\).*/\1/p')"
      if [ -n "${height}" ] && [ "${height}" -ge 2 ]; then
        echo "PASS: Gaia running, committed height=${height}, healthcheck /ready=200"
        exit 0
      fi
    fi
  fi
  sleep 1
done

echo "FAIL: Gaia did not reach ready=true with height >= 2"
echo "--- container logs ---"
docker logs "${CONTAINER_NAME}" || true
echo "--- gaiad.log ---"
docker exec "${CONTAINER_NAME}" tail -n 40 /chain/gaiad.log 2>/dev/null || true
echo "--- sidecar.log ---"
docker exec "${CONTAINER_NAME}" tail -n 40 /chain/sidecar.log 2>/dev/null || true
exit 1
