#!/usr/bin/env bash
# 重启三个服务（保留各自 SQLite 数据），然后以重启模式续跑演练第二阶段。
# 默认续跑计费演练；设置 DEMO=port 可续跑既有携转演练。
set -euo pipefail
cd "$(dirname "$0")"
./stop_services.sh || true
sleep 1
./run_services.sh

if [ "${DEMO:-billing}" = "port" ]; then
  ctx="${RESTART_CONTEXT:?need RESTART_CONTEXT env var from the portability demo}"
  DEMO_AFTER_RESTART=1 RESTART_CONTEXT="$ctx" .venv/bin/python tests/demo_scenario.py
elif [ "${DEMO:-billing}" = "contact" ]; then
  ctx="${CC_RESTART_CONTEXT:?need CC_RESTART_CONTEXT env var from the contact center demo}"
  CC_AFTER_RESTART=1 CC_RESTART_CONTEXT="$ctx" .venv/bin/python -I tests/demo_contact_center.py
elif [ "${DEMO:-billing}" = "recycle" ]; then
  ctx="${RECYCLE_RESTART_CONTEXT:?need RECYCLE_RESTART_CONTEXT env var from the number recycle demo}"
  RECYCLE_AFTER_RESTART=1 RECYCLE_RESTART_CONTEXT="$ctx" .venv/bin/python -I tests/demo_number_recycle.py
else
  ctx="${BILLING_RESTART_CONTEXT:?need BILLING_RESTART_CONTEXT env var from the billing demo}"
  DEMO_AFTER_RESTART=1 BILLING_RESTART_CONTEXT="$ctx" .venv/bin/python tests/demo_billing.py
fi
