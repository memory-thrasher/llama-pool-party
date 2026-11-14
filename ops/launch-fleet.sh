#!/usr/bin/env bash
# launch-fleet.sh - the ONE script that launches the whole local pool fleet:
#
#   coordinator  (pool_demo db, 127.0.0.1:8125)
#   router1      (0.0.0.0:8000, swap-fleet.ini: 27B + Qwen-Drive-4B loaded,
#                 gemma present but unloaded - it contends Vulkan2 with router2)
#   router2      (127.0.0.1:8123, second 27B on Vulkan2 -> pool-text-md has two copies)
#
# Self-contained: it owns the topology (ports, presets, devices, db, the
# router2 recipe) and reuses run-demo.sh only as the bring-up engine for the
# coordinator+router1 pair. No external knowledge or manual steps needed.
#
#   ./launch-fleet.sh            stop any running fleet, launch all three, verify
#   ./launch-fleet.sh --smoke    + run-demo smoke pass (pi turn + coordinator sizing)
#   ./launch-fleet.sh --status   what is running
#   ./launch-fleet.sh --stop     stop the whole fleet (recorded PIDs)
#
# Idempotent: safe to re-run. The db (pool_demo) is KEPT across runs (the
# owner's 2026-11-13 decision: the fresh pool_demo state stands); use
# run-demo.sh --stop --drop-db manually to reset it.
#
# LAUNCH SITE: the owner's terminal (host context: postgres is invisible
# from the agent's jailed namespace).
set -uo pipefail

OPS="$(cd "$(dirname "$0")" && pwd)"
ROOT="$(dirname "$OPS")"
DEMO_DIR="$ROOT/loop/demo"
FORK="$ROOT/llama.cpp-pool"
FORK_BIN="$FORK/build-vulkan/bin/llama-server"
# same ICD selection as the production router: Vulkan0/1/2 mean the same cards
VK_DRIVER_FILES="/usr/share/vulkan/icd.d/nvidia_icd.json:/opt/ai-mesa/share/vulkan/icd.d/radeon_icd.x86_64.json"
MODELS_SRC=/mnt/data/ai_models

ROUTER1_PORT=8000
ROUTER2_PORT=8123
COORD_PORT=8125
DB=pool_demo
PRESET1="$OPS/swap-fleet.ini"
R2_DIR="$DEMO_DIR/router2"

ROUTER1_ID_FILE="$DEMO_DIR/router-id"     # run-demo persists this
ROUTER2_ID_FILE="$DEMO_DIR/router2-id"
# router2's canonical dir; second-router/ is the pre-launch-fleet location
# (the running instance from 2026-11-13 lives there) - stop/status check both
R2_LEGACY="$DEMO_DIR/second-router"

log()  { printf '\033[36m[fleet]\033[0m %s\n' "$*"; }
warn() { printf '\033[33m[fleet][warn]\033[0m %s\n' "$*"; }
die()  { printf '\033[31m[fleet][error]\033[0m %s\n' "$*" >&2; exit 1; }

TS=$(date +%Y%m%d-%H%M%S)
LOG="$DEMO_DIR/launch-$TS.log"
RESULT="$DEMO_DIR/launch-$TS.result"
# on a terminal: live output + log file; otherwise: log file only
if [ -t 1 ]; then
  exec > >(tee "$LOG") 2>&1
else
  exec > "$LOG" 2>&1
fi
echo "FAIL" > "$RESULT"

MODE="launch"; SMOKE=0
for a in "$@"; do
  case "$a" in
    --smoke)  SMOKE=1 ;;
    --status) MODE="status" ;;
    --stop)   MODE="stop" ;;
    -h|--help) grep '^# ' "$0" | sed 's/^# //'; exit 0 ;;
    *) die "unknown argument: $a (see --help)" ;;
  esac
done

# --- helpers -------------------------------------------------------------------
port_holder() { ss -ltnp 2>/dev/null | grep ":$1 " | head -1 | sed 's/.*users:(\([^)]*\)).*/\1/' ; }

kill_pid() { # $1=pid $2=label
  local pid="$1" label="$2"
  [ -n "$pid" ] && [ "$pid" != "null" ] || return 0
  if kill -0 "$pid" 2>/dev/null; then
    log "stopping $label (pid $pid)"
    kill "$pid" 2>/dev/null || true
  fi
  for i in $(seq 1 20); do kill -0 "$pid" 2>/dev/null || break; sleep 0.5; done
  if kill -0 "$pid" 2>/dev/null; then
    warn "$label (pid $pid) did not exit in 10s - KILL"
    kill -9 "$pid" 2>/dev/null || true
  fi
}

wait_port_free() { # $1=port
  for i in $(seq 1 15); do
    curl -s --max-time 1 "http://127.0.0.1:$1/v1/models" >/dev/null 2>&1 || break
    curl -s --max-time 1 "http://127.0.0.1:$1/healthz"  >/dev/null 2>&1 || break
    sleep 1
  done
  if curl -s --max-time 1 "http://127.0.0.1:$1/v1/models" >/dev/null 2>&1 || \
     curl -s --max-time 1 "http://127.0.0.1:$1/healthz"  >/dev/null 2>&1; then
    die "port $1 still held after stop (holder: $(port_holder $1)) - not continuing"
  fi
}

# --- --status ------------------------------------------------------------------
if [ "$MODE" = "status" ]; then
  S1="$DEMO_DIR/state.json"; S2="$R2_DIR/state.json"; S3="$R2_LEGACY/state.json"
  python3 - "$S1" "$S2" "$S3" <<'PY'
import json, os, sys
def show(path, name):
    try:
        s = json.load(open(path))
    except Exception:
        print(f"{name}: not running (no state at {path})")
        return
    def alive(pid):
        try: os.kill(int(pid), 0); return True
        except Exception: return False
    if "router_pid" in s:
        print(f"{name}: started {s.get('started_at','?')}")
        print(f"  router:      pid={s['router_pid']} {'UP' if alive(s['router_pid']) else 'DOWN'}  http://127.0.0.1:{s.get('port')}")
        if s.get("coord_pid"):
            print(f"  coordinator: pid={s['coord_pid']} {'UP' if alive(s['coord_pid']) else 'DOWN'}  http://127.0.0.1:{s.get('coord_port')}")
        print(f"  work dir:    {s.get('work')}")
    else:
        print(f"{name}: pid={s.get('router_pid','?')} {'UP' if alive(s.get('router_pid')) else 'DOWN'}  port={s.get('port')}")
show(sys.argv[1], "router1 + coordinator")
if os.path.exists(sys.argv[2]):
    show(sys.argv[2], "router2")
elif os.path.exists(sys.argv[3]):
    show(sys.argv[3], "router2 (legacy dir; the next launch migrates it)")
else:
    print("router2: not running (no state at " + sys.argv[2] + ")")
PY
  exit 0
fi

# --- --stop ---------------------------------------------------------------------
stop_router2() { # $1 = state file dir
  local dir="$1" state="$1/state.json"
  [ -f "$state" ] || return 0
  local r2pid children
  r2pid=$(python3 -c "import json; print(json.load(open('$state'))['router_pid'])")
  # the router's model children (a SIGKILL of the router would orphan them
  # holding their VRAM) - captured before the kill, reaped after if needed
  children="$(pgrep -P "$r2pid" 2>/dev/null | tr '\n' ' ' || true)"
  kill_pid "$r2pid" "router2 ($dir)"
  for c in $children; do
    if kill -0 "$c" 2>/dev/null; then warn "router2 child $c survived - killing"; kill "$c" 2>/dev/null || true; fi
  done
  rm -f "$state"
}

if [ "$MODE" = "stop" ]; then
  if [ -f "$DEMO_DIR/state.json" ]; then
    "$OPS/run-demo.sh" --stop || warn "run-demo --stop reported a problem - verifying by port"
  fi
  stop_router2 "$R2_DIR"; stop_router2 "$R2_LEGACY"
  for p in "$ROUTER1_PORT" "$ROUTER2_PORT" "$COORD_PORT"; do wait_port_free "$p"; done
  log "fleet stopped (all three ports free)"
  exit 0
fi

# --- stop any running fleet (idempotent re-launch) -------------------------------
log "stopping any running fleet (if any)"
if [ -f "$DEMO_DIR/state.json" ]; then
  "$OPS/run-demo.sh" --stop || warn "run-demo --stop reported a problem - verifying by port"
fi
stop_router2 "$R2_DIR"; stop_router2 "$R2_LEGACY"
for p in "$ROUTER1_PORT" "$ROUTER2_PORT" "$COORD_PORT"; do wait_port_free "$p"; done
log "ports free"

# --- preflight -------------------------------------------------------------------
[ -x "$FORK_BIN" ] || die "fork Vulkan build missing: $FORK_BIN"
[ -f "$PRESET1" ] || die "fleet preset missing: $PRESET1"
command -v psql >/dev/null || die "psql missing (host context required)"
psql -v ON_ERROR_STOP=1 -q -X -d "user=sid dbname=postgres" -c "select 1" >/dev/null || die "postgres unreachable (psql -d 'user=sid dbname=postgres')"
# no-download policy: every preset section must resolve to a file on disk
python3 - "$PRESET1" "$MODELS_SRC" <<'PY' || die "preset references missing model files (fix the preset or the models dir)"
import os, sys
preset, mdir = sys.argv[1], sys.argv[2]
aliases = [l.strip()[1:-1].strip() for l in open(preset)
           if l.strip().startswith("[") and l.strip().endswith("]")]
missing = [a for a in aliases if not os.path.isfile(os.path.join(mdir, a + ".gguf"))]
if missing:
    print("missing: " + ", ".join(missing), file=sys.stderr)
    sys.exit(1)
PY
log "preflight OK"

# --- router1 + coordinator (run-demo as the bring-up engine) ---------------------
# tags: the owner's class mapping (Qwen-Drive* = image-capable -> its own class)
TAGS=(Qwen3.8-27B-Q4_K_M=pool-text-md
      gemma-4-26B-A4B-it-UD-Q6_K=pool-text-md
      Qwen-Drive-1.0-4B-Q5_K_M=pool-image-text-xs)
# keep the db: the owner's 2026-11-13 decision - pool_demo's state stands
# across launches (a reset is a deliberate act: run-demo.sh --stop --drop-db)
log "bringing up coordinator + router1 (model loads take a couple of minutes)"
RUN_DEMO_ARGS=(--router-config "$PRESET1" --host 0.0.0.0
  --port "$ROUTER1_PORT" --coord-port "$COORD_PORT" --db "$DB" --keep-db)
[ "$SMOKE" = 1 ] && RUN_DEMO_ARGS+=(--smoke)
for t in "${TAGS[@]}"; do RUN_DEMO_ARGS+=(--tag "$t"); done
timeout 2700 "$OPS/run-demo.sh" "${RUN_DEMO_ARGS[@]}"
RC=$?
[ "$RC" = 0 ] || die "coordinator+router1 bring-up failed (rc=$RC; see $LOG)"

# --- router2: the second 27B copy (Vulkan2, pool-text-md) --------------------------
log "bringing up router2 (second 27B copy on Vulkan2)"
mkdir -p "$R2_DIR/models"
R2_27B="Qwen3.8-27B-Q4_K_M"
[ -f "$MODELS_SRC/$R2_27B.gguf" ] || die "router2 model missing: $MODELS_SRC/$R2_27B.gguf"
ln -sf "$MODELS_SRC/$R2_27B.gguf" "$R2_DIR/models/$R2_27B.gguf"

# stable router identity across launches (coordinator history stays coherent)
mkdir -p "$R2_DIR/models/.pool"
if [ -f "$ROUTER2_ID_FILE" ]; then cp "$ROUTER2_ID_FILE" "$R2_DIR/models/.pool/router-id"; fi

cat > "$R2_DIR/preset.ini" <<'EOF'
[Qwen3.8-27B-Q4_K_M]
tags = pool-text-md
device = Vulkan2
ctx-size = 262144
gpu-layers = 99
fit = off
cache-type-k = q4_0
cache-type-v = q4_0
parallel = 1
kvu = 1
cache-ram = 18165
load-on-startup = 1
EOF

LD_LIBRARY_PATH="$FORK/build-vulkan/bin" LLAMA_POOL_TOKEN=admin VK_DRIVER_FILES="$VK_DRIVER_FILES" \
  setsid "$FORK_BIN" --models-dir "$R2_DIR/models" --models-preset "$R2_DIR/preset.ini" \
    --jinja --host 127.0.0.1 --port "$ROUTER2_PORT" --offline \
    --pool-server "http://127.0.0.1:$COORD_PORT" \
    > "$R2_DIR/router.log" 2>&1 &
R2_PID=$!
# verify the recorded pid is really the router (a wrapper pid would break --stop)
sleep 1
if ! tr '\0' ' ' < "/proc/$R2_PID/cmdline" 2>/dev/null | grep -q "llama-server"; then
  ACTUAL=$(ss -ltnp 2>/dev/null | grep ":$ROUTER2_PORT " | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
  [ -n "$ACTUAL" ] || die "cannot find the router2 process (recorded pid $R2_PID is not llama-server)"
  log "recorded pid was a wrapper ($R2_PID) - using the real router pid $ACTUAL"
  R2_PID=$ACTUAL
fi
echo "$R2_PID" > "$R2_DIR/router.pid"
log "router2 starting (pid $R2_PID)"

# wait for the router2 HTTP plane (model load ~1 min)
R2_WAIT=900
for i in $(seq 1 "$R2_WAIT"); do
  if curl -s --max-time 2 "http://127.0.0.1:$ROUTER2_PORT/v1/models" | grep -q '"data"'; then break; fi
  kill -0 "$R2_PID" 2>/dev/null || { tail -30 "$R2_DIR/router.log"; die "router2 died at startup"; }
  sleep 1
done
curl -s --max-time 2 "http://127.0.0.1:$ROUTER2_PORT/v1/models" | grep -q '"data"' || { tail -30 "$R2_DIR/router.log"; die "router2 not answering after $R2_WAIT s"; }
log "router2 up"

# persist the stable router2 id
if [ -f "$R2_DIR/models/.pool/router-id" ]; then cp "$R2_DIR/models/.pool/router-id" "$ROUTER2_ID_FILE"; fi

# state (for --status / --stop)
cat > "$R2_DIR/state.json" <<EOF
{"started_at":"$(date -u +%FT%TZ)","router_pid":$R2_PID,"port":$ROUTER2_PORT,"model":"$R2_27B","device":"Vulkan2","class":"pool-text-md","note":"second 27B copy; launched by launch-fleet.sh"}
EOF

# --- verify the whole fleet ------------------------------------------------------
log "verifying the fleet"
FAIL=""

curl -s --max-time 3 "http://127.0.0.1:$COORD_PORT/healthz" | grep -q ok || FAIL="$FAIL coordinator-healthy"

for p in "$ROUTER1_PORT" "$ROUTER2_PORT"; do
  if ! curl -s --max-time 3 "http://127.0.0.1:$p/pool/status" | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get("pool") and d.get("connected") else 1)'; then
    FAIL="$FAIL router-$p-pool-connected"
  fi
done

# class membership: pool-text-md must have BOTH 27B copies, pool-image-text-xs the 4B.
# the advertisement lands a few seconds after the router's HTTP plane, so poll.
MEM_MD=0; MEM_IMG=0; NCTX=0
for i in $(seq 1 60); do
  CLASSES=$(curl -s --max-time 3 -H "Authorization: Bearer admin" "http://127.0.0.1:$COORD_PORT/pool/classes" || true)
  MEM_MD=$(echo "$CLASSES" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(next((c["member_count"] for c in d.get("classes",[]) if c["tag"]=="pool-text-md"), 0))' 2>/dev/null || echo 0)
  MEM_IMG=$(echo "$CLASSES" | python3 -c 'import json,sys; d=json.load(sys.stdin); print(next((c["member_count"] for c in d.get("classes",[]) if c["tag"]=="pool-image-text-xs"), 0))' 2>/dev/null || echo 0)
  # the class entries carry meta.n_ctx (stock pi reads that for its context window)
  NCTX=$(curl -s --max-time 3 "http://127.0.0.1:$ROUTER1_PORT/v1/models" | python3 -c '
import json,sys
cat = json.load(sys.stdin)["data"]
e = next((m for m in cat if m["id"] == "pool-text-md"), None)
print((e or {}).get("meta", {}).get("n_ctx", 0))' 2>/dev/null || echo 0)
  [ "$MEM_MD" -ge 2 ] && [ "$MEM_IMG" -ge 1 ] && [ "$NCTX" = "262144" ] && break
  sleep 1
done
# >= both 27B copies are in (a stale row from a prior fleet can only add, the
# coordinator's startup GC reaps it); >= 1 the 4B. exact counts would false
# alarm during a quick relaunch where the prior fleet's row is still fresh.
[ "$MEM_MD" -ge 2 ] || FAIL="$FAIL pool-text-md-members=$MEM_MD(want >=2)"
[ "$MEM_IMG" -ge 1 ] || FAIL="$FAIL pool-image-text-xs-members=$MEM_IMG(want >=1)"
[ "$NCTX" = "262144" ] || FAIL="$FAIL pool-text-md-meta-ctx=$NCTX(want 262144)"
log "classes: pool-text-md=$MEM_MD member(s) ctx=$NCTX, pool-image-text-xs=$MEM_IMG member(s)"

if [ -n "$FAIL" ]; then
  echo "FAIL" > "$RESULT"
  die "fleet verification failed:$FAIL"
fi
echo "SUCCESS" > "$RESULT"

echo
cat <<EOF

============================================================
 fleet is up (all checks passed)
============================================================
 router1:      http://127.0.0.1:$ROUTER1_PORT   (0.0.0.0 bind; logs: see run-demo output)
 router2:      http://127.0.0.1:$ROUTER2_PORT   (logs: $R2_DIR/router.log)
 coordinator:  http://127.0.0.1:$COORD_PORT     (portal: same, token admin; logs: see run-demo output)
 db:           $DB (kept across launches)

 fleet classes: pool-text-md (2x 27B: Vulkan0 + Vulkan2),
                pool-image-text-xs (Qwen-Drive-4B, Vulkan1)
                gemma: loaded on demand only (load-on-startup=0)

 status:   $0 --status
 stop:     $0 --stop
============================================================
EOF
log "done (result: $RESULT)"
