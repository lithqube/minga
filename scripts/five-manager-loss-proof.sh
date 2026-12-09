#!/usr/bin/env bash
# Live proof for issue #287: a 5-manager cluster loses 2 managers (the Raft
# leader among them) and keeps working — running tasks stay running, a deploy
# and a scale both commit through the new leader, and every JetStream stream
# still has a leader on a 5-server NATS cluster with --nats-replicas 3.
#
#   scripts/five-manager-loss-proof.sh [MINGA_BIN] [MINGA_CTL_BIN] [NATS_SERVER_BIN]
#
# Everything binds 127.0.0.1 and managers run with --runtime mock (in-memory
# tasks), so the script works on a macOS build host; the Raft membership and
# the JetStream R3 replication topology are the real ones. The WireGuard mesh
# is Linux-only and skipped off Linux, which does not affect Raft or the bus.
#
# Ports: NATS client 14401-14405, route 14501-14505, monitor 14601-14605;
# Raft 15051-15055; API 13751-13755; metrics 16101-16105; wg 15821-15825.
set -euo pipefail

ROOT=$(cd "$(dirname "$0")/.." && pwd)
MINGA=${1:-$ROOT/target/debug/minga}
MINGA_CTL=${2:-$ROOT/target/debug/minga-ctl}
NATS_SERVER=${3:-nats-server}
TOKEN=proof-token
WORK=$(mktemp -d "${TMPDIR:-/tmp}/five-manager-loss.XXXXXX")

cleanup() {
  for pidfile in "$WORK"/*.pid; do
    [[ -e "$pidfile" ]] && kill "$(cat "$pidfile")" 2>/dev/null || true
  done
  if [[ "${KEEP:-0}" == 1 ]]; then echo "kept $WORK"; else rm -rf "$WORK"; fi
}
trap cleanup EXIT

echo "== build: $($MINGA --version) / nats-server $($NATS_SERVER --version)"
echo "work dir: $WORK (KEEP=1 to keep it)"

api() { # api MANAGER_INDEX METHOD PATH [DATA]
  local i=$1 method=$2 path=$3 data=${4:-}
  if [[ -n "$data" ]]; then
    curl -fsS -X "$method" -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
      -d "$data" "http://127.0.0.1:$((13750 + i))$path"
  else
    curl -fsS -X "$method" -H "Authorization: Bearer $TOKEN" "http://127.0.0.1:$((13750 + i))$path"
  fi
}

ready() { # ready MANAGER_INDEX: /readyz answers 200, or fail after 60s
  local i=$1
  for _ in $(seq 1 120); do
    if curl -fsS "http://127.0.0.1:$((16100 + i))/readyz" >/dev/null 2>&1; then return 0; fi
    if ! kill -0 "$(cat "$WORK/m$i.pid")" 2>/dev/null; then
      echo "manager $i exited:"; tail -20 "$WORK/m$i.log"; return 1
    fi
    sleep 0.5
  done
  echo "manager $i not ready after 60s:"; tail -20 "$WORK/m$i.log"; return 1
}

# --- 5-server NATS cluster, JetStream on each, route TLS off (loopback) ---
start_nats() {
  local routes="nats://127.0.0.1:14501,nats://127.0.0.1:14502,nats://127.0.0.1:14503,nats://127.0.0.1:14504,nats://127.0.0.1:14505"
  for i in 1 2 3 4 5; do
    mkdir -p "$WORK/nats$i"
    "$NATS_SERVER" -js -n "n$i" -p $((14400 + i)) -m $((14600 + i)) -sd "$WORK/nats$i" \
      --cluster_name minga5 --cluster "nats://127.0.0.1:$((14500 + i))" --routes "$routes" \
      >>"$WORK/nats$i.log" 2>&1 &
    echo $! >"$WORK/nats$i.pid"
  done
  for i in 1 2 3 4 5; do
    for _ in $(seq 1 120); do
      curl -fsS "http://127.0.0.1:$((14600 + i))/healthz" >/dev/null 2>&1 && break
      sleep 0.5
    done
    curl -fsS "http://127.0.0.1:$((14600 + i))/healthz" >/dev/null
  done
  echo "== NATS cluster up: 5 servers, JetStream R3 assigned by minga (--nats-replicas 3)"
}

# --- managers: 1 bootstraps alone, 2-5 join and are added over the API -----
start_manager() { # start_manager INDEX [join]
  local i=$1 join=${2:-}
  mkdir -p "$WORK/m$i"
  local args=(manager --node-id "$i" --runtime mock --data-dir "$WORK/m$i" \
    --bind "127.0.0.1:$((15050 + i))" --nats-url "nats://127.0.0.1:$((14400 + i))" \
    --nats-replicas 3 --api-bind "127.0.0.1:$((13750 + i))" \
    --metrics-bind "127.0.0.1:$((16100 + i))" --wg-endpoint "127.0.0.1:$((15820 + i))")
  [[ "$join" == join ]] && args+=(--join)
  MINGA_API_TOKEN=$TOKEN "$MINGA" "${args[@]}" >"$WORK/m$i.log" 2>&1 &
  echo $! >"$WORK/m$i.pid"
}

leader_id() { # leader_id: which running manager reports minga_raft_leader 1
  local i
  for i in 1 2 3 4 5; do
    [[ -e "$WORK/m$i.pid" ]] || continue
    kill -0 "$(cat "$WORK/m$i.pid")" 2>/dev/null || continue
    if curl -fsS "http://127.0.0.1:$((16100 + i))/metrics" 2>/dev/null \
      | grep -q "^minga_raft_leader 1"; then
      echo "$i"; return 0
    fi
  done
  return 1
}

wait_voters() { # wait until all five managers are voters
  for _ in $(seq 1 120); do
    local voters
    voters=$(api 1 GET /minga/managers 2>/dev/null || echo "[]")
    [[ "$voters" == "[1,2,3,4,5]" ]] && { echo "== voters: $voters"; return 0; }
    sleep 1
  done
  echo "voters did not reach [1,2,3,4,5]: $(api 1 GET /minga/managers || true)"; return 1
}

stream_leaders_ok() { # every JetStream stream on a surviving server has a leader
  local srv=$1 names name leader
  names=$(nats stream ls --server "nats://127.0.0.1:$srv" --json 2>/dev/null | jq -r '.[]')
  [[ -n "$names" ]] || { echo "no streams visible on server $srv"; return 1; }
  for name in $names; do
    leader=$(nats stream info "$name" --server "nats://127.0.0.1:$srv" --json 2>/dev/null | jq -r '.cluster.leader // empty')
    if [[ -z "$leader" ]]; then
      echo "stream $name has no leader on server $srv"; return 1
    fi
    echo "  stream $name leader: $leader"
  done
  echo "== every JetStream stream has a leader (streams: $names)"
  return 0
}

start_nats

cat >"$WORK/compose.yaml" <<'EOF'
services:
  web:
    image: nginx:alpine
EOF
cat >"$WORK/compose2.yaml" <<'EOF'
services:
  api:
    image: nginx:alpine
EOF

start_manager 1
ready 1
for i in 2 3 4 5; do
  start_manager "$i" join
  sleep 1
  api 1 POST /minga/managers "{\"id\":$i,\"raft_addr\":\"127.0.0.1:$((15050 + i))\"}" >/dev/null
  echo "added manager $i as learner"
done
wait_voters
for i in 2 3 4 5; do ready "$i"; done

LEADER=$(leader_id) || { echo "no leader before the loss"; exit 1; }
API=$((13750 + LEADER))
export MINGA_API_URL="http://127.0.0.1:$API" MINGA_API_TOKEN=$TOKEN
"$MINGA" deploy -c "$WORK/compose.yaml" web --wait 30
echo "== deployed stack web before the loss"

MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" context delete proof >/dev/null 2>&1 || true
MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" context add proof --endpoint "http://127.0.0.1:$API" --use >/dev/null
MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" stack ps web
echo "== stack web running before the loss"

OTHER=$(( LEADER % 5 + 1 ))
echo "== killing managers $LEADER (leader) and $OTHER"
kill -9 "$(cat "$WORK/m$LEADER.pid")" "$(cat "$WORK/m$OTHER.pid")"
rm -f "$WORK/m$LEADER.pid" "$WORK/m$OTHER.pid"

# A surviving manager answers the API once the new leader is elected.
SURVIVOR=""
for i in 1 2 3 4 5; do
  if [[ "$i" != "$LEADER" && "$i" != "$OTHER" ]]; then SURVIVOR=$i; break; fi
done
for _ in $(seq 1 120); do
  api "$SURVIVOR" GET /v1.41/services >/dev/null 2>&1 && break
  sleep 1
done
ready "$SURVIVOR"
# The rest of the proof talks to a surviving manager, not the dead leader.
API=$((13750 + SURVIVOR))
export MINGA_API_URL="http://127.0.0.1:$API"
MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" context delete proof >/dev/null 2>&1 || true
MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" context add proof --endpoint "http://127.0.0.1:$API" --use >/dev/null
for i in 1 2 3 4 5; do
  [[ -e "$WORK/m$i.pid" ]] && ready "$i"
done
echo "== the 3 surviving managers elected a new leader and are ready"

for _ in $(seq 1 60); do NEW_LEADER=$(leader_id) && break; sleep 1; done
echo "== new leader: $NEW_LEADER (was $LEADER)"
[[ "$NEW_LEADER" != "$LEADER" && "$NEW_LEADER" != "$OTHER" && -n "$NEW_LEADER" ]]

MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" stack ps web
echo "== running services keep running after losing 2 managers"

"$MINGA" deploy -c "$WORK/compose2.yaml" api --wait 30
echo "== deploy after the loss succeeded"

MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" service scale --replicas 3 web.web
sleep 3
MINGA_CTL_TOKEN=$TOKEN "$MINGA_CTL" stack ps web
echo "== scale after the loss succeeded"

stream_leaders_ok 14403   # a surviving NATS server

echo "== PASS: 5-manager cluster survived losing 2 managers (leader included)"
