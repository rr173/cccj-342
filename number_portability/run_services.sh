#!/usr/bin/env bash
# 启动两个独立服务（各自独立 SQLite 数据库）。
set -euo pipefail
cd "$(dirname "$0")"
PY=.venv/bin/python
mkdir -p data logs

export SWITCH_DB="$PWD/data/switch.db"
export NUMBER_DB="$PWD/data/number.db"
export SWITCH_URL="http://127.0.0.1:8001"

echo "starting switch simulator on :8001 (db=$SWITCH_DB)"
"$PY" -m uvicorn switch_app.main:app --host 127.0.0.1 --port 8001 \
    > logs/switch.log 2>&1 &
SWITCH_PID=$!
echo "starting number management on :8000 (db=$NUMBER_DB)"
"$PY" -m uvicorn number_app.main:app --host 127.0.0.1 --port 8000 \
    > logs/number.log 2>&1 &
NUMBER_PID=$!
echo "$SWITCH_PID" > logs/switch.pid
echo "$NUMBER_PID" > logs/number.pid

for i in $(seq 1 40); do
  if curl -sf http://127.0.0.1:8001/health >/dev/null && \
     curl -sf http://127.0.0.1:8000/health >/dev/null; then
    echo "both services healthy (switch pid=$SWITCH_PID, number pid=$NUMBER_PID)"
    exit 0
  fi
  sleep 0.5
done
echo "services failed to become healthy; see logs/" >&2
exit 1
