"""账务服务读取「交换机模拟时钟」的只读小工具。

账务库不保存模拟时钟：时钟只在交换机的 sim_clock 里，账务通过真实 HTTP 读取。
读取失败时返回 (0, False) —— 调用方必须据此退化到「只认已生效分配」，
绝不能凭猜测把一个号码判给可能尚未生效的新账户。
"""
import os

import httpx

SWITCH_URL = os.environ.get("SWITCH_URL", "http://127.0.0.1:8001")
_cache: dict = {"clock": None, "ok": False}


def ledger_clock_now() -> tuple[int, bool]:
    try:
        with httpx.Client(base_url=SWITCH_URL, timeout=2) as client:
            resp = client.get("/contact-center/clock")
            resp.raise_for_status()
            clock = int(resp.json()["clock_now"])
    except Exception:
        # 读不到时钟：绝不假设号码已被再发放；只认显式生效的分配
        return (_cache["clock"] if _cache["clock"] is not None else 0), False
    _cache["clock"] = clock
    _cache["ok"] = True
    return clock, True
