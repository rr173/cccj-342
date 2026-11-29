#!/usr/bin/env /workspace/number_portability/.venv/bin/python
"""客服排队演示的一键复跑：
  1) 清空三个库 -> 启动三服务 -> 跑第一阶段（排队/分派/到期/席位保留）
  2) 保留数据重启三服务 -> 跑第二阶段（重启后查询、继续分派与核清未决接听）
每一步都有断言，任一失败即非零退出。可复跑。
"""
import os
import re
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
PY = os.path.join(ROOT, ".venv", "bin", "python")


def run(cmd: list[str], env: dict | None = None, capture: bool = False) -> str:
    full_env = {**os.environ, **(env or {})}
    proc = subprocess.run(
        cmd, cwd=ROOT, env=full_env, text=True,
        capture_output=capture or env is not None or False,
    )
    if proc.returncode != 0:
        if capture:
            sys.stdout.write(proc.stdout or "")
            sys.stderr.write(proc.stderr or "")
        raise SystemExit(f"command failed ({proc.returncode}): {' '.join(cmd)}")
    return proc.stdout or ""


def main() -> int:
    # 每次从干净状态开始，保证可复跑
    subprocess.run([os.path.join(ROOT, "stop_services.sh")], cwd=ROOT)
    subprocess.run(["rm", "-rf", os.path.join(ROOT, "data"), os.path.join(ROOT, "logs")])
    run([os.path.join(ROOT, "run_services.sh")])

    phase1 = run([PY, "-I", "tests/demo_contact_center.py"], capture=True)
    sys.stdout.write(phase1)
    m = re.search(r"CC_RESTART_CONTEXT=(\{.*\})", phase1)
    if not m:
        raise SystemExit("first phase did not emit restart context")
    ctx = m.group(1)

    # 保留数据重启三服务，进入第二阶段
    subprocess.run([os.path.join(ROOT, "stop_services.sh")], cwd=ROOT)
    run([os.path.join(ROOT, "run_services.sh")])
    phase2 = run(
        [PY, "-I", "tests/demo_contact_center.py"],
        env={"CC_AFTER_RESTART": "1", "CC_RESTART_CONTEXT": ctx},
        capture=True,
    )
    sys.stdout.write(phase2)

    fail = len(re.findall(r"^\[FAIL\]", phase1 + phase2, re.M))
    print(f"\n客服排队演示全部阶段合计检查项失败数：{fail}")
    return 1 if fail else 0


if __name__ == "__main__":
    raise SystemExit(main())
