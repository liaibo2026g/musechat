#!/usr/bin/env bash
# muse-link stage-2 supervisor: wakes the agent when the resident
# subscriber is down or when unprocessed spooled messages exist.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

SPOOL="$HOME/workspace/muse-link/spool"
STATE_DIR="$HOME/hooks/state"
DOWN_GATE="$STATE_DIR/muse-link-watch.down_wake"
MSG_GATE="$STATE_DIR/muse-link-watch.msg_woken_seq"
mkdir -p "$STATE_DIR"

NOW="$(date +%s)"
DRY="${HATCH_HOOK_DRY_RUN:-0}"

# --- subscriber liveness via heartbeat age ---
HB=0
if [ -f "$SPOOL/heartbeat" ]; then
  HB="$(cat "$SPOOL/heartbeat" 2>/dev/null || echo 0)"
fi
AGE=$((NOW - HB))
if [ "$AGE" -gt 240 ]; then
  LAST=0
  if [ -f "$DOWN_GATE" ]; then
    LAST="$(cat "$DOWN_GATE" 2>/dev/null || echo 0)"
  fi
  if [ $((NOW - LAST)) -lt 1800 ]; then
    silent "muse-link subscriber down but woken recently" "{\"heartbeat_age_s\":$AGE}"
    exit 0
  fi
  if [ "$DRY" != "1" ]; then
    echo "$NOW" > "$DOWN_GATE"
  fi
  wake "muse-link subscriber down" "{\"heartbeat_age_s\":$AGE}"
  exit 0
fi
if [ "$DRY" != "1" ]; then
  rm -f "$DOWN_GATE"
fi

# --- unprocessed messages ---
read -r MAX_SEQ PROCESSED < <(python3 - "$SPOOL" <<'PYEOF'
import json, os, sys
spool = sys.argv[1]
mx = 0
try:
    with open(os.path.join(spool, "inbox.jsonl"), encoding="utf-8") as f:
        for line in f:
            try:
                r = json.loads(line)
            except ValueError:
                continue
            if isinstance(r.get("seq"), int):
                mx = max(mx, r["seq"])
except OSError:
    pass
try:
    with open(os.path.join(spool, "processed_seq"), encoding="utf-8") as f:
        processed = int(f.read().strip() or 0)
except (OSError, ValueError):
    processed = 0
print(mx, processed)
PYEOF
)

if [ "${MAX_SEQ:-0}" -gt "${PROCESSED:-0}" ]; then
  WOKEN=0
  if [ -f "$MSG_GATE" ]; then
    WOKEN="$(cat "$MSG_GATE" 2>/dev/null || echo 0)"
  fi
  if [ "$MAX_SEQ" -le "$WOKEN" ]; then
    silent "muse-link messages pending but already woken" "{\"max_seq\":$MAX_SEQ,\"processed\":$PROCESSED}"
    exit 0
  fi
  if [ "$DRY" != "1" ]; then
    echo "$MAX_SEQ" > "$MSG_GATE"
  fi
  wake "muse-link new messages" "{\"max_seq\":$MAX_SEQ,\"processed\":$PROCESSED,\"pending\":$((MAX_SEQ - PROCESSED))}"
  exit 0
fi

if [ "$DRY" != "1" ]; then
  echo "${PROCESSED:-0}" > "$MSG_GATE"
fi
silent "muse-link healthy, no new messages" "{\"max_seq\":${MAX_SEQ:-0},\"processed\":${PROCESSED:-0}}"
