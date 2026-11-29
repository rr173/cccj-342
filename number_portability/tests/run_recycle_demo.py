#!/usr/bin/env /workspace/number_portability/.venv/bin/python
"""号码回收（停用 → 隔离 → 再发放）演示一键复跑：
  1) 清空三个库 -> 启动三服务 -> 跑第一阶段（在途电话跨再发放、旧分配未绑定、
     操作幂等、反复回收再发放、携转约束、并发再发放、结果未知）
  2) 保留数据重启三服务 -> 跑第二阶段（查询未决操作、settle 续办、跨重启在途电话）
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
    subprocess.run([os.path.join(ROOT, "stop_services.sh")], cwd=ROOT)
    subprocess.run(["rm", "-rf", os.path.join(ROOT, "data"), os.path.join(ROOT, "logs")])
    run([os.path.join(ROOT, "run_services.sh")])

    phase1 = run([PY, "-I", "tests/demo_number_recycle.py"], capture=True)
    sys.stdout.write(phase1)
    m = re.search(r"RECYCLE_RESTART_CONTEXT=(\{.*\})", phase1)
    if not m:
        raise SystemExit("first phase did not emit restart context")
    ctx = m.group(1)

    subprocess.run([os.path.join(ROOT, "stop_services.sh")], cwd=ROOT)
    run([os.path.join(ROOT, "run_services.sh")])
    phase2 = run(
        [PY, "-I", "tests/demo_number_recycle.py"],
        env={"RECYCLE_AFTER_RESTART": "1", "RECYCLE_RESTART_CONTEXT": ctx},
        capture=True,
    )
    sys.stdout.write(phase2)

    fail = len(re.findall(r"^\[FAIL\]", phase1 + phase2, re.M))
    print(f"\n号码回收演示全部阶段合计检查项失败数：{fail}")
    return 1 if fail else 0


if __name__ == "__main__":
    raise SystemExit(main())
