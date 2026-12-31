#!/usr/bin/env bash
set -euo pipefail

GAIA_IMAGE="${GAIA_IMAGE:-ghcr.io/cosmos/gaia:v29.2.1}"
PROBE_IMAGE="${PROBE_IMAGE:-debian:trixie-slim}"
CHAIN_ID="cosmoshub-phase0-1"
WORK_ROOT="$(mktemp -d /tmp/cosmos-phase0-XXXXXX)"
PROBE_BIN="${WORK_ROOT}/phase0-probe"
CONTAINERS=()

cleanup() {
  for c in "${CONTAINERS[@]}"; do
    docker rm -f "$c" >/dev/null 2>&1 || true
  done
  # Files inside WORK_ROOT may be owned by UID 1025 with 0700 perms; clean inside container as root.
  docker run --rm --user 0 -v "${WORK_ROOT}:/work" "$PROBE_IMAGE" sh -c 'rm -rf /work/* /work/.[!.]* /work/..?*' >/dev/null 2>&1 || true
  rm -rf "$WORK_ROOT"
}
trap cleanup EXIT

echo "==> Building static CGO_ENABLED=0 phase0-probe binary"
CGO_ENABLED=0 go build -o "$PROBE_BIN" ./cmd/phase0-probe
chmod 0755 "$PROBE_BIN"

init_chain() {
  local dir="$1"
  local app_backend="$2"
  local fast_gov="${3:-false}"

  mkdir -p "$dir"
  chmod 0777 "$dir"

  docker run --rm \
    -v "${dir}:/chain" \
    --entrypoint sh \
    "$GAIA_IMAGE" -c "
set -eu
HOME=/chain
gaiad init phase0-node --chain-id ${CHAIN_ID} --home /chain >/dev/null 2>&1
gaiad keys add validator --keyring-backend test --home /chain >/dev/null 2>&1
VAL_ADDR=\$(gaiad keys show validator -a --keyring-backend test --home /chain)
gaiad genesis add-genesis-account \"\$VAL_ADDR\" 1000000000000uatom --home /chain >/dev/null 2>&1
gaiad genesis gentx validator 500000000000uatom --chain-id ${CHAIN_ID} --keyring-backend test --home /chain >/dev/null 2>&1
gaiad genesis collect-gentxs --home /chain >/dev/null 2>&1

# Configure fast block times, bind RPC to 0.0.0.0:26657, keep REST/LCD disabled.
# Note: ghcr.io/cosmos/gaia:v22.2.0 compiles cometbft-db with goleveldb while cosmos-db
# supports pebbledb natively via app-db-backend in app.toml.
sed -i 's/timeout_commit = \"5s\"/timeout_commit = \"500ms\"/' /chain/config/config.toml
sed -i 's|laddr = \"tcp://127.0.0.1:26657\"|laddr = \"tcp://0.0.0.0:26657\"|' /chain/config/config.toml
sed -i 's/^db_backend = .*/db_backend = \"goleveldb\"/' /chain/config/config.toml
sed -i 's/^app-db-backend = .*/app-db-backend = \"${app_backend}\"/' /chain/config/app.toml
sed -i 's/^minimum-gas-prices = .*/minimum-gas-prices = \"0uatom\"/' /chain/config/app.toml
sed -i 's/\"stake\"/\"uatom\"/g' /chain/config/genesis.json
"

  if [ "$fast_gov" = "true" ]; then
    docker run --rm --user 1025:1025 -v "${dir}:/chain" python:3-slim python3 -c '
import json
p = "/chain/config/genesis.json"
with open(p) as f:
    g = json.load(f)
gov = g["app_state"]["gov"]["params"]
gov["voting_period"] = "8s"
gov["expedited_voting_period"] = "4s"
gov["min_deposit"] = [{"denom": "uatom", "amount": "1"}]
gov["expedited_min_deposit"] = [{"denom": "uatom", "amount": "2"}]
with open(p, "w") as f:
    json.dump(g, f)
'
  fi
}

wait_for_height() {
  local cname="$1"
  local rpc_url="$2"
  local target="$3"
  local deadline=$((SECONDS + 60))
  while [ "$SECONDS" -lt "$deadline" ]; do
    local state
    state="$(docker inspect --format '{{.State.Status}}' "$cname")"
    if [ "$state" != "running" ]; then
      echo "container ${cname} stopped unexpectedly (state=${state}):" >&2
      docker logs --tail 40 "$cname" >&2
      return 1
    fi
    if out="$("$PROBE_BIN" rpc-probe --rpc "$rpc_url" 2>/dev/null)"; then
      h="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["abci_info"]["last_block_height"])' <<<"$out")"
      if [ "$h" -ge "$target" ]; then
        echo "$h"
        return 0
      fi
    fi
    sleep 0.5
  done
  echo "timed out waiting for height ${target} on ${rpc_url}" >&2
  docker logs --tail 40 "$cname" >&2
  return 1
}

run_ro_probe() {
  local data_dir="$1"
  shift
  docker run --rm \
    --user 1025:1025 \
    -v "${data_dir}:/data:ro" \
    -v "${PROBE_BIN}:/usr/local/bin/phase0-probe:ro" \
    "$PROBE_IMAGE" \
    /usr/local/bin/phase0-probe "$@"
}

test_ro_backend() {
  local backend="$1"
  local port="$2"
  local cname="phase0-gaia-${backend}-$$"
  local dir="${WORK_ROOT}/${backend}"

  echo ""
  echo "================================================================"
  echo "TEST: Read-only DB height extraction (${backend}) on :ro mount"
  echo "================================================================"

  init_chain "$dir" "$backend" "false"

  CONTAINERS+=("$cname")
  docker run -d --name "$cname" \
    -p "127.0.0.1:${port}:26657" \
    -v "${dir}:/chain" \
    "$GAIA_IMAGE" --home /chain >/dev/null

  local rpc_url="http://127.0.0.1:${port}"
  local live_h
  live_h="$(wait_for_height "$cname" "$rpc_url" 5)"
  echo "  -> Node running (app-db-backend=${backend}), observed /abci_info height=${live_h}"

  echo "  -> Files in application.db: $(docker run --rm --user 1025:1025 -v "${dir}/data:/data:ro" "$PROBE_IMAGE" ls /data/application.db | tr '\n' ' ')"

  echo "  -> Verifying :ro probe FAILS with lock conflict (exit code 3) while node is running..."
  local lock_rc=0
  local lock_out
  lock_out="$(run_ro_probe "${dir}/data" db-height --data-dir /data --backend "$backend" 2>&1)" || lock_rc=$?
  if [ "$lock_rc" -ne 3 ] || ! grep -q "database is locked by another process" <<<"$lock_out"; then
    echo "FAIL: expected exit code 3 with lock conflict while node running, got rc=${lock_rc}: ${lock_out}" >&2
    exit 1
  fi
  echo "  -> Confirmed live-writer lock detection (rc=${lock_rc}): ${lock_out}"

  echo "  -> Stopping gaiad gracefully (SIGTERM)..."
  docker stop -t 30 "$cname" >/dev/null

  echo "  -> Running phase0-probe db-height on kernel-enforced :ro mount as UID 1025:1025..."
  local ro_out
  ro_out="$(run_ro_probe "${dir}/data" db-height --data-dir /data --backend "$backend")"
  echo "$ro_out"

  local ro_h
  ro_h="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["height"])' <<<"$ro_out")"
  if [ "$ro_h" -lt "$live_h" ]; then
    echo "FAIL: offline RO height (${ro_h}) < last observed live height (${live_h})" >&2
    exit 1
  fi
  echo "PASS (${backend}): offline RO height=${ro_h} >= observed live height=${live_h}"
}

test_governance_upgrade() {
  local port="$1"
  local cname="phase0-gaia-gov-$$"
  local dir="${WORK_ROOT}/gov"
  local plan_name="v-phase0-test"

  echo ""
  echo "================================================================"
  echo "TEST: Governance upgrade ABCI queries (:26657 only) & local halt"
  echo "================================================================"

  init_chain "$dir" "pebbledb" "true"

  CONTAINERS+=("$cname")
  docker run -d --name "$cname" \
    -p "127.0.0.1:${port}:26657" \
    -v "${dir}:/chain" \
    "$GAIA_IMAGE" --home /chain >/dev/null

  local rpc_url="http://127.0.0.1:${port}"
  local start_h
  start_h="$(wait_for_height "$cname" "$rpc_url" 3)"
  echo "  -> Chain running at height=${start_h} (REST port 1317 disabled)"

  echo "  -> Checking rpc-probe before proposal..."
  "$PROBE_BIN" rpc-probe --rpc "$rpc_url" --applied-plan "$plan_name"

  local target_h=$((start_h + 30))
  echo "  -> Submitting software-upgrade proposal '${plan_name}' for height ${target_h}..."

  local gov_auth
  gov_auth="$(docker exec "$cname" gaiad query auth module-account gov --home /chain -o json | python3 -c 'import json,sys; d=json.load(sys.stdin); print(d["account"]["value"]["address"] if "value" in d["account"] else d["account"]["base_account"]["address"])')"

  cat >"${dir}/proposal.json" <<EOF
{
  "messages": [
    {
      "@type": "/cosmos.upgrade.v1beta1.MsgSoftwareUpgrade",
      "authority": "${gov_auth}",
      "plan": {
        "name": "${plan_name}",
        "height": "${target_h}",
        "info": "{\"phase0\":true}"
      }
    }
  ],
  "deposit": "10000000uatom",
  "title": "Phase 0 test upgrade",
  "summary": "Validate ABCI CurrentPlan, AppliedPlan, and local halt upgrade-info.json"
}
EOF

  docker exec "$cname" gaiad tx gov submit-proposal /chain/proposal.json \
    --from validator --keyring-backend test --chain-id "$CHAIN_ID" \
    --home /chain --fees 1000000uatom --gas 500000 -y

  # Wait for proposal 1 to enter voting period before voting.
  local prop_deadline=$((SECONDS + 15))
  while [ "$SECONDS" -lt "$prop_deadline" ]; do
    if docker exec "$cname" gaiad query gov proposal 1 --home /chain -o json 2>/dev/null | grep -q "VOTING_PERIOD"; then
      break
    fi
    sleep 1
  done

  docker exec "$cname" gaiad tx gov vote 1 yes \
    --from validator --keyring-backend test --chain-id "$CHAIN_ID" \
    --home /chain --fees 1000000uatom --gas 300000 -y

  echo "  -> Voted YES on proposal 1; polling :26657/abci_query CurrentPlan..."
  local deadline=$((SECONDS + 30))
  local saw_plan="false"
  while [ "$SECONDS" -lt "$deadline" ]; do
    if probe_out="$("$PROBE_BIN" rpc-probe --rpc "$rpc_url" --applied-plan "$plan_name" 2>/dev/null)"; then
      got_name="$(python3 -c 'import json,sys; p=json.load(sys.stdin).get("current_plan"); print(p["name"] if p else "")' <<<"$probe_out")"
      got_h="$(python3 -c 'import json,sys; p=json.load(sys.stdin).get("current_plan"); print(p["height"] if p else 0)' <<<"$probe_out")"
      if [ "$got_name" = "$plan_name" ] && [ "$got_h" = "$target_h" ]; then
        echo "  -> Confirmed CurrentPlan over :26657/abci_query!"
        echo "$probe_out"
        saw_plan="true"
        break
      fi
    fi
    sleep 1
  done
  if [ "$saw_plan" != "true" ]; then
    echo "FAIL: did not observe CurrentPlan(${plan_name}, ${target_h}) via :26657/abci_query" >&2
    docker logs --tail 50 "$cname" >&2
    exit 1
  fi

  echo "  -> Polling :ro mount for data/upgrade-info.json (simulating healthcheck sidecar /upgrade-info)..."
  # Note: On Cosmos SDK v0.50 + CometBFT v0.38, consensus.(*State).receiveRoutine recovers
  # the upgrade panic and stops the consensus reactor WITHOUT terminating the gaiad process!
  # Therefore the operator must detect upgrade-info.json via the sidecar and gracefully stop the Pod.
  local halt_deadline=$((SECONDS + 60))
  local ui_out=""
  while [ "$SECONDS" -lt "$halt_deadline" ]; do
    if ui_out="$(run_ro_probe "${dir}/data" upgrade-info --data-dir /data 2>/dev/null)"; then
      echo "  -> Detected upgrade-info.json on :ro mount while container state=$(docker inspect --format '{{.State.Status}}' "$cname")!"
      echo "$ui_out"
      break
    fi
    sleep 1
  done

  if [ -z "$ui_out" ]; then
    echo "FAIL: did not observe data/upgrade-info.json at upgrade height ${target_h}" >&2
    docker logs --tail 50 "$cname" >&2
    exit 1
  fi

  local ui_name ui_h
  ui_name="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["name"])' <<<"$ui_out")"
  ui_h="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["height"])' <<<"$ui_out")"
  if [ "$ui_name" != "$plan_name" ] || [ "$ui_h" != "$target_h" ]; then
    echo "FAIL: upgrade-info mismatch: got (${ui_name}, ${ui_h}), want (${plan_name}, ${target_h})" >&2
    exit 1
  fi

  echo "  -> Observing RPC /status & /abci_info while halted at upgrade boundary..."
  "$PROBE_BIN" rpc-probe --rpc "$rpc_url" --applied-plan "$plan_name" || true

  echo "  -> Gracefully stopping halted gaiad container (SIGTERM, as CosmosFullNode would)..."
  docker stop -t 30 "$cname" >/dev/null

  echo "  -> Reading offline RO application.db height after graceful stop..."
  local db_out
  db_out="$(run_ro_probe "${dir}/data" db-height --data-dir /data --backend pebbledb)"
  echo "$db_out"

  local db_h expected_db_h=$((target_h - 1))
  db_h="$(python3 -c 'import json,sys; print(json.load(sys.stdin)["height"])' <<<"$db_out")"
  if [ "$db_h" != "$expected_db_h" ]; then
    echo "FAIL: expected halted application.db height=${expected_db_h}, got ${db_h}" >&2
    exit 1
  fi

  echo "PASS (governance): CurrentPlan + AppliedPlan (:26657 only), upgrade-info.json=(${ui_name}@${ui_h}) detected live on :ro mount, halted app height=${db_h}"
}

test_ro_backend "pebbledb" 26661
test_ro_backend "goleveldb" 26662
test_governance_upgrade 26663

echo ""
echo "ALL PHASE 0 DOCKER VALIDATIONS PASSED!"
