#!/usr/bin/env bash
# 重启两个服务（保留各自 SQLite 数据），然后以重启模式续跑演练第二阶段。
set -euo pipefail
cd "$(dirname "$0")"
./stop_services.sh || true
sleep 1
./run_services.sh
ctx="${RESTART_CONTEXT:?need RESTART_CONTEXT env var from first demo run}"
DEMO_AFTER_RESTART=1 RESTART_CONTEXT="$ctx" .venv/bin/python tests/demo_scenario.py
