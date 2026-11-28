"""共享预付费通话 + 既有携转系统的端到端 HTTP 演练（可复跑）。

三个独立服务、各自独立 SQLite、彼此只通过真实 HTTP 通信：
  号码管理 :8000 / 交换机 :8001 / 账务 :8002
交换机不直接读写账务库；账务授权、接入确认、用量通知、挂机回复都可能
丢失/重复/延迟/乱序，演练覆盖这些路径以及重启后的核清。

用法（服务已由 ./run_services.sh 启动）：
  .venv/bin/python tests/demo_billing.py
"""
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

NUMBER = "http://127.0.0.1:8000"
SWITCH = "http://127.0.0.1:8001"
LEDGER = "http://127.0.0.1:8002"

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, bool(cond), detail))
    print(f"[{PASS if cond else FAIL}] {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        check.failed += 1
check.failed = 0


def section(title: str) -> None:
    print("\n" + "=" * 78 + f"\n{title}\n" + "=" * 78)


def wait_healthy(base: str) -> None:
    for _ in range(40):
        try:
            if httpx.get(base + "/health", timeout=2).status_code == 200:
                return
        except httpx.HTTPError:
            pass
        time.sleep(0.5)
    raise RuntimeError(f"service not healthy: {base}")


def jpost(url: str, payload: dict | None = None, **kw) -> httpx.Response:
    return httpx.post(url, json=payload or {}, timeout=15, **kw)


# ---------------------------------------------------------------- 准备

def seed_and_bind(tag: str, numbers: list[str], carrier: str, price: int,
                  recharge: int, enabled: bool = True, account_id: str | None = None) -> str:
    """开户、绑号、充值、设价、启用。返回 account_id。"""
    account_id = account_id or f"acct-{tag}"
    jpost(LEDGER + "/accounts", {"account_id": account_id}).raise_for_status()
    jpost(NUMBER + "/admin/seed", {"numbers": [
        {"number": n, "owner": carrier, "endpoint": "ap-A-1"} for n in numbers
    ]}).raise_for_status()
    for n in numbers:
        r = jpost(LEDGER + "/subscribers/bind",
                  {"account_id": account_id, "number": n})
        if r.status_code != 200:
            raise RuntimeError(f"bind failed: {r.status_code} {r.text}")
    jpost(LEDGER + "/carriers/price",
          {"carrier": carrier, "price_per_block": price}).raise_for_status()
    if recharge:
        r = jpost(LEDGER + "/subscribers/recharge", {
            "account_id": account_id,
            "recharge_id": f"rc-{tag}-{recharge}-{len(results)}",
            "amount": recharge,
        })
        r.raise_for_status()
    if enabled:
        jpost(LEDGER + f"/accounts/{account_id}/enable").raise_for_status()
    return account_id


def select(number: str) -> dict:
    r = jpost(NUMBER + "/calls/select", {"number": number})
    r.raise_for_status()
    return r.json()


def select_via_switch(number: str) -> dict:
    """直接走交换机原有接口（不经号码管理服务封装），验证它同样纳入计费。"""
    r = jpost(SWITCH + "/calls/select", {"number": number})
    r.raise_for_status()
    return r.json()


def confirm_via_switch(call_id: str, accept: bool = True, **kw) -> httpx.Response:
    return jpost(SWITCH + f"/calls/{call_id}/confirm", {"accept": accept, **kw})


def confirm(call_id: str, accept: bool = True, **kw) -> httpx.Response:
    return jpost(NUMBER + f"/calls/{call_id}/confirm", {"accept": accept, **kw})


def advance(call_id: str, seconds: int, **kw) -> httpx.Response:
    return jpost(SWITCH + f"/calls/{call_id}/advance",
                 {"to_seconds": seconds, **kw})


def hangup(call_id: str, **kw) -> httpx.Response:
    return jpost(SWITCH + f"/calls/{call_id}/hangup", kw)


def acct(account_id: str) -> dict:
    return httpx.get(LEDGER + f"/accounts/{account_id}", timeout=5).json()


def ledger_call(call_id: str) -> dict:
    return httpx.get(LEDGER + f"/calls/{call_id}", timeout=5).json()


def switch_call(call_id: str) -> dict:
    return httpx.get(SWITCH + f"/calls/{call_id}", timeout=5).json()


def summary() -> dict:
    return httpx.get(LEDGER + "/operations/summary", timeout=5).json()


def total_recharged() -> int:
    """以账务服务自己的充值流水为准，用于“金额能与充值总额核对”。"""
    entries = httpx.get(LEDGER + "/wallet/entries").json()["entries"]
    return sum(e["amount"] for e in entries if e["entry_type"] == "RECHARGE")


# ---------------------------------------------------------------- 场景一
# 基础计费：接通即一段、60 秒恰一段、61 秒两段、单价冻结、幂等充值

def scenario_basic_metering() -> None:
    section("场景 1：接通即一段；60 秒=1 段，61 秒=2 段；充值按单号幂等；未启用账户不计费")
    acct_id = seed_and_bind("basic", ["13910000001"], "CarrierA", price=10,
                            recharge=100)
    # 幂等充值：同单号重复提交金额不变
    first = jpost(LEDGER + "/subscribers/recharge", {
        "account_id": acct_id, "recharge_id": "rc-idem-1", "amount": 30,
    }).json()
    again = jpost(LEDGER + "/subscribers/recharge", {
        "account_id": acct_id, "recharge_id": "rc-idem-1", "amount": 30,
    }).json()
    conflict = jpost(LEDGER + "/subscribers/recharge", {
        "account_id": acct_id, "recharge_id": "rc-idem-1", "amount": 99,
    })
    before = acct(acct_id)
    check("1.1 同充值单号重复提交幂等、金额不变；改金额同单号被拒(409)",
          first["idempotent"] is False and again["idempotent"] is True
          and conflict.status_code == 409
          and before["recharge_total"] == 130,
          f"recharge_total={before['recharge_total']}")

    # 60 秒恰为一段
    c = select("13910000001")
    r = confirm(c["call_id"])
    check("1.2 接通后账务立即产生第一段费用（接通即一段）",
          r.status_code == 200 and r.json()["billed"] is True
          and ledger_call(c["call_id"])["charged_amount"] == 10,
          f"charged={ledger_call(c['call_id'])['charged_amount']}")
    advance(c["call_id"], 60).raise_for_status()
    call = ledger_call(c["call_id"])
    check("1.3 累计 60 秒仍为一段（60 秒恰为一段）",
          switch_call(c["call_id"])["elapsed_seconds"] == 60
          and call["charged_blocks"] == 1 and call["charged_amount"] == 10,
          f"blocks={call['charged_blocks']} amount={call['charged_amount']}")

    # 重复推进到同一/更小目标不重复消耗
    advance(c["call_id"], 60).raise_for_status()
    advance(c["call_id"], 30).raise_for_status()
    call = ledger_call(c["call_id"])
    check("1.4 重复或较小的推进目标不重复消耗",
          call["charged_blocks"] == 1 and call["charged_amount"] == 10,
          f"blocks={call['charged_blocks']}")

    # 61 秒 -> 两段
    advance(c["call_id"], 61).raise_for_status()
    call = ledger_call(c["call_id"])
    check("1.5 累计 61 秒为两段",
          call["charged_blocks"] == 2 and call["charged_amount"] == 20,
          f"blocks={call['charged_blocks']} amount={call['charged_amount']}")

    # 调价后，本通电话仍按接通时冻结价；新呼叫用新价
    jpost(LEDGER + "/carriers/price", {"carrier": "CarrierA", "price_per_block": 99}
          ).raise_for_status()
    advance(c["call_id"], 120).raise_for_status()
    call = ledger_call(c["call_id"])
    check("1.6 调价不改写已在途通话：120 秒仍按冻结价 10 计 2 段=20",
          call["price_per_block"] == 10 and call["charged_blocks"] == 2
          and call["charged_amount"] == 20,
          f"price={call['price_per_block']} amount={call['charged_amount']}")
    hangup(c["call_id"]).raise_for_status()
    c2 = select("13910000001")
    confirm(c2["call_id"]).raise_for_status()
    new_call = ledger_call(c2["call_id"])
    check("1.7 调价后新接通呼叫使用新单价 99",
          new_call["price_per_block"] == 99 and new_call["charged_amount"] == 99,
          f"price={new_call['price_per_block']}")
    hangup(c2["call_id"]).raise_for_status()
    # 还原单价，方便后续场景可读
    jpost(LEDGER + "/carriers/price", {"carrier": "CarrierA", "price_per_block": 10})

    # 未启用账户：不计费仍可接通
    acct_id2 = seed_and_bind("b_open", ["13910000002"], "CarrierA", price=10,
                             recharge=100, enabled=False)
    c3 = select("13910000002")
    r3 = confirm(c3["call_id"])
    adv = advance(c3["call_id"], 130).json()
    check("1.8 未启用账户的新呼叫不计费但仍可接通（启用后才计费）",
          r3.status_code == 200 and r3.json()["billed"] is False
          and adv["charged"] is False
          and acct(acct_id2)["charged_total"] == 0,
          f"billed={r3.json().get('billed')}")
    hangup(c3["call_id"]).raise_for_status()

    # 启用后新呼叫计费
    jpost(LEDGER + f"/accounts/{acct_id2}/enable").raise_for_status()
    c4 = select("13910000002")
    r4 = confirm(c4["call_id"])
    check("1.9 启用账户后的新呼叫纳入计费",
          r4.json()["billed"] is True
          and ledger_call(c4["call_id"])["charged_amount"] == 10)
    hangup(c4["call_id"]).raise_for_status()

    # 直接从交换机原有接口进入的呼叫，同样必须纳入计费
    c5 = select_via_switch("13910000001")
    r5 = confirm_via_switch(c5["call_id"])
    call5 = ledger_call(c5["call_id"])
    check("1.10 从交换机原有接口进入的呼叫同样纳入计费（无需经管理服务）",
          r5.status_code == 200 and r5.json().get("billed") is True
          and call5["charged_amount"] == 10 and call5["carrier"] == "CarrierA",
          f"billed={r5.json().get('billed')} amount={call5['charged_amount']}")
    hangup(c5["call_id"]).raise_for_status()


# ---------------------------------------------------------------- 场景二
# 共享余额竞争：一个账户多个号码；支用权不能重复给

def scenario_shared_balance() -> None:
    section("场景 2：账户绑定多号码、共享余额；已给出的支用权不能再给另一通电话")
    # 单价 100，充值 150：第一段付得起，没有余钱再给第二通第一段
    acct_id = seed_and_bind("shared", ["13910000010", "13910000011"], "CarrierA",
                            price=100, recharge=150)
    c1 = select("13910000010")
    r1 = confirm(c1["call_id"])
    a = acct(acct_id)
    check("2.1 第一通接通，占用 100；另一号码共享同一账户",
          r1.status_code == 200 and a["charged_total"] == 100
          and a["held"] == 0 and len(a["numbers"]) == 2
          and a["available"] == 50,
          f"available={a['available']}")

    c2 = select("13910000011")
    r2 = confirm(c2["call_id"])
    check("2.2 同账户另一号码首段付不起 -> 拒绝接通(402/FAILED)，不收费",
          r2.status_code == 200 and r2.json()["call_status"] == "FAILED"
          and ledger_call(c2["call_id"])["status"] == "DENIED",
          f"call_status={r2.json().get('call_status')}")
    a = acct(acct_id)
    check("2.3 被拒绝的呼叫不产生费用、不占用余额",
          a["charged_total"] == 100 and a["held"] == 0 and a["available"] == 50,
          str(a))

    # 并发竞争：充值到刚好够 3 段，同时抢 3 通首段
    jpost(LEDGER + "/subscribers/recharge", {
        "account_id": acct_id, "recharge_id": "rc-shared-race", "amount": 250,
    }).raise_for_status()
    # 此时可用 = 150(充值150-已扣100) + 250 = 300 => 刚好 3 个首段
    a = acct(acct_id)
    contenders = ["13910000010", "13910000011", "13910000010", "13910000011"]

    def race(n: str) -> dict:
        c = select(n)
        r = confirm(c["call_id"])
        return {"selected": c, "confirm": r.json(), "status": r.status_code}

    with ThreadPoolExecutor(max_workers=len(contenders)) as pool:
        outcomes = [f.result() for f in [pool.submit(race, n) for n in contenders]]
    winners = [o for o in outcomes if o["confirm"].get("call_status") == "CONNECTED"]
    denied = [o for o in outcomes if o["confirm"].get("call_status") == "FAILED"]
    a = acct(acct_id)
    check("2.4 并发抢首段：只有余额允许的呼叫接通，其余被拒，无超支",
          len(winners) == 3 and len(denied) == 1 and a["available"] >= 0
          and a["charged_total"] == 400,
          f"winners={len(winners)} denied={len(denied)} available={a['available']}")

    for o in winners:
        hangup(o["selected"]["call_id"]).raise_for_status()
    a = acct(acct_id)
    check("2.5 全部挂机后余额归集、无残留占用",
          a["held"] == 0 and a["available"] == a["recharge_total"] - a["charged_total"],
          f"available={a['available']} held={a['held']}")


# ---------------------------------------------------------------- 场景三
# 跨计费段停话：付不起下一段 -> 最多推进到已付段末秒并自动结束

def scenario_multi_block_stop() -> None:
    section("场景 3：跨计费段停话——不足时最多到已付段末秒并自动结束，未付费时长不发生")
    # 单价 10，充值 25：可付 2 段（20），第 3 段不足
    acct_id = seed_and_bind("stop", ["13910000020"], "CarrierA", price=10,
                            recharge=25)
    c = select("13910000020")
    confirm(c["call_id"]).raise_for_status()
    # 推进到 150 秒（3 段）——付不起第 3 段
    r = advance(c["call_id"], 150)
    body = r.json()
    call = ledger_call(c["call_id"])
    sw = switch_call(c["call_id"])
    check("3.1 付不起下一段：呼叫最多推进到已付段末秒(120)并自动结束",
          body.get("stopped") is True and sw["elapsed_seconds"] == 120
          and sw["call_status"] == "HUNG_UP",
          f"elapsed={sw['elapsed_seconds']} status={sw['call_status']}")
    check("3.2 只按已发生的 2 段收费，120 秒=2 段=20，未付费时长没有发生",
          call["charged_blocks"] == 2 and call["charged_amount"] == 20
          and acct(acct_id)["charged_total"] == 20,
          f"charged={call['charged_amount']}")
    a = acct(acct_id)
    check("3.3 停机后释放未消费资金，剩余 5 可供同账户其他电话使用",
          a["held"] == 0 and a["available"] == 5, str(a))

    # 正常挂机按交换机已发生的累计秒数结算。余额只剩 5 < 单价 10，首段付不起，
    # 因此新呼叫应被拒绝（不会因为“余额没清零”而放行）。
    c2 = select("13910000020")
    r2 = confirm(c2["call_id"])
    check("3.4 剩余 5 不足一段：新呼叫首段付不起被拒，未接通不收费",
          r2.json()["call_status"] == "FAILED"
          and acct(acct_id)["charged_total"] == 20
          and acct(acct_id)["available"] == 5,
          f"call_status={r2.json().get('call_status')}")

    # 正常挂机按交换机已发生的累计秒数结算：再充 25（总可用 30）后 100 秒=2 段
    jpost(LEDGER + "/subscribers/recharge", {
        "account_id": acct_id, "recharge_id": "rc-stop-normal", "amount": 25,
    }).raise_for_status()
    c3 = select("13910000020")
    confirm(c3["call_id"]).raise_for_status()
    advance(c3["call_id"], 100).raise_for_status()  # 2 段=20
    hangup(c3["call_id"]).raise_for_status()
    call3 = ledger_call(c3["call_id"])
    check("3.5 正常挂机按交换机已发生的 100 秒结算为 2 段=20，占用归零",
          call3["status"] == "ENDED" and call3["charged_amount"] == 20
          and acct(acct_id)["held"] == 0,
          f"status={call3['status']} amount={call3['charged_amount']}")


# ---------------------------------------------------------------- 场景四
# 携转中的在途呼叫：收入归选择时运营商；携转不转移余额

def scenario_port_in_flight() -> None:
    section("场景 4：携转中的在途呼叫——收入归选择时运营商，携转不转移账户余额")
    num = "13910000030"
    acct_id = seed_and_bind("port", [num], "CarrierA", price=20, recharge=100)
    jpost(LEDGER + "/carriers/price", {"carrier": "CarrierB", "price_per_block": 50}
          ).raise_for_status()

    # 携转前选择并接通一通电话（运营商 CarrierA，价 20）
    c = select(num)
    confirm(c["call_id"]).raise_for_status()
    advance(c["call_id"], 61).raise_for_status()  # 2 段=40

    # 携转 A->B（既有系统流程）
    jpost(NUMBER + "/endpoints/prepare", {
        "numbers": [num], "carrier": "CarrierB", "endpoint": "ap-B-9",
    }).raise_for_status()
    pr = jpost(NUMBER + "/port-requests", {
        "numbers": [num], "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-9",
    }).json()
    jpost(SWITCH + f"/switches/{pr['switch_id']}/execute",
          {"outcome": "succeed"}).raise_for_status()
    rec = jpost(NUMBER + f"/port-requests/{pr['port_id']}/reconcile", {}).json()

    # 在途呼叫继续推进：仍按 CarrierA/20 计费
    advance(c["call_id"], 120).raise_for_status()  # 3 段=60
    call = ledger_call(c["call_id"])
    check("4.1 携转成功后归属转 CarrierB，但携转不改写在途电话的运营商与单价",
          rec["status"] == "SWITCH_SUCCEEDED"
          and httpx.get(NUMBER + f"/numbers/{num}").json()["owner"] == "CarrierB"
          and call["carrier"] == "CarrierA" and call["price_per_block"] == 20
          and call["generation"] == c["generation"],
          f"owner=CarrierB, call_carrier={call['carrier']} price={call['price_per_block']}")
    hangup(c["call_id"]).raise_for_status()

    # 携转后新呼叫：运营商 CarrierB、价 50
    c2 = select(num)
    confirm(c2["call_id"]).raise_for_status()
    call2 = ledger_call(c2["call_id"])
    check("4.2 携转后的新呼叫按新运营商 CarrierB/单价 50 计费",
          call2["carrier"] == "CarrierB" and call2["price_per_block"] == 50
          and call2["charged_amount"] == 50,
          f"carrier={call2['carrier']} price={call2['price_per_block']}")
    hangup(c2["call_id"]).raise_for_status()

    # 账户余额不随携转迁移：号码仍绑原账户，余额仍在该账户
    a = acct(acct_id)
    check("4.3 携转不转移账户余额：号码仍绑原账户、余额留原账户",
          num in a["numbers"] and a["available"] == a["recharge_total"] - a["charged_total"],
          f"available={a['available']} recharge={a['recharge_total']}")
    # 收入归属：CarrierA 得 60，CarrierB 得 50
    rev = {r["carrier"]: r["revenue"] for r in summary()["carrier_revenue"]}
    check("4.4 各运营商收入分别记账：CarrierA 含 60、CarrierB 含 50",
          rev.get("CarrierA", 0) >= 60 and rev.get("CarrierB", 0) >= 50,
          f"CarrierA={rev.get('CarrierA')} CarrierB={rev.get('CarrierB')}")


# ---------------------------------------------------------------- 场景五
# 回复丢失/重复/延迟/乱序：接入确认、用量、挂机；结束不复活

def scenario_message_faults() -> None:
    section("场景 5：授权/确认/用量/挂机回复丢失、重复、乱序；结束的呼叫不得复活")
    seed_and_bind("faults", ["13910000040"], "CarrierA", price=10,
                  recharge=100)

    # 5a 接入确认回复丢失：交换机实际已接通，客户端收到 504
    c = select("13910000040")
    r = confirm(c["call_id"], drop_billing_reply=True)
    sw = switch_call(c["call_id"])
    check("5.1 接入确认回复丢失：交换机已是 CONNECTED，账务已扣第一段（结果未知不等于没发生）",
          r.status_code == 504 and sw["call_status"] == "CONNECTED"
          and ledger_call(c["call_id"])["charged_amount"] == 10,
          f"http={r.status_code} switch={sw['call_status']}")

    # 5b 用量通知丢失（交换机推进了时间但账务没收到），随后交换机核清补送
    advance(c["call_id"], 130, simulate_lost_usage=True).raise_for_status()
    lost = ledger_call(c["call_id"])
    check("5.2 用量通知丢失时账务仍按已知状态占用，不误释放",
          lost["charged_blocks"] == 1, f"blocks={lost['charged_blocks']}")
    jpost(SWITCH + f"/calls/{c['call_id']}/sync-billing").raise_for_status()
    synced = ledger_call(c["call_id"])
    check("5.3 交换机重启/核清补送后账务追平真实秒数（130 秒=3 段=30）",
          synced["charged_blocks"] == 3 and synced["charged_amount"] == 30,
          f"blocks={synced['charged_blocks']} amount={synced['charged_amount']}")

    # 5d 乱序/重复用量：先报 200 再报 60，不得回退也不重复扣
    jpost(LEDGER + "/calls/usage", {"call_id": c["call_id"], "switch_seconds": 200,
                                    "report_id": "dup-a"}).raise_for_status()
    before = ledger_call(c["call_id"])["charged_amount"]
    jpost(LEDGER + "/calls/usage", {"call_id": c["call_id"], "switch_seconds": 60,
                                    "report_id": "dup-b"}).raise_for_status()
    jpost(LEDGER + "/calls/usage", {"call_id": c["call_id"], "switch_seconds": 200,
                                    "report_id": "dup-a"}).raise_for_status()
    after = ledger_call(c["call_id"])["charged_amount"]
    check("5.4 乱序/重复用量通知不回退、不重复扣费",
          after == before == 40, f"before={before} after={after}")

    # 5e 挂机回复丢失：交换机已 HUNG_UP，客户端 504
    r = hangup(c["call_id"], drop_reply=True)
    check("5.5 挂机回复丢失后交换机已结束，账务按真实秒数结算",
          r.status_code == 504 and switch_call(c["call_id"])["call_status"] == "HUNG_UP"
          and ledger_call(c["call_id"])["status"] == "ENDED",
          f"http={r.status_code}")

    # 5f 结束后的迟到确认/用量/挂机不得复活或再扣
    amount_before = ledger_call(c["call_id"])["charged_amount"]
    confirm(c["call_id"])
    late_usage = jpost(LEDGER + "/calls/usage",
                       {"call_id": c["call_id"], "switch_seconds": 999,
                        "report_id": "late"}).json()
    hangup(c["call_id"])
    call = ledger_call(c["call_id"])
    check("5.6 已结束通话不被迟到确认/用量/挂机复活，也不再扣费",
          call["status"] == "ENDED" and call["charged_amount"] == amount_before
          and late_usage.get("accepted") is False,
          f"status={call['status']} amount={call['charged_amount']}")

    # 5g 挂机通知丢失：账务仍以为进行中，交换机核清后按真实秒数结算并释放
    c2 = select("13910000040")
    confirm(c2["call_id"]).raise_for_status()
    advance(c2["call_id"], 90).raise_for_status()  # 2 段
    hangup(c2["call_id"], simulate_lost_hangup=True).raise_for_status()
    mid = ledger_call(c2["call_id"])
    check("5.7 挂机通知丢失：交换机已结束而账务保持占用（未知不当成未发生）",
          switch_call(c2["call_id"])["call_status"] == "HUNG_UP"
          and mid["status"] == "ACTIVE",
          f"ledger={mid['status']}")
    jpost(SWITCH + f"/calls/{c2['call_id']}/sync-billing").raise_for_status()
    fin = ledger_call(c2["call_id"])
    check("5.8 核清后按真实秒数结算并释放占用，不重复扣费",
          fin["status"] == "ENDED" and fin["charged_amount"] == 20,
          f"status={fin['status']} amount={fin['charged_amount']}")


# ---------------------------------------------------------------- 场景五之二
# 授权回复丢失：账务已占用资金，交换机没拿到回复，重试仍幂等、不会双倍占用

def scenario_lost_authorize_reply() -> None:
    section("场景 5b：授权回复丢失——资金已占用、呼叫未接通；重试幂等、不重复占用")
    acct_id = seed_and_bind("authlost", ["13910000041"], "CarrierA", price=10,
                            recharge=30)
    c = select("13910000041")
    r = confirm(c["call_id"], simulate_lost_authorize_reply=True)
    sw = switch_call(c["call_id"])
    a = acct(acct_id)
    check("5b.1 授权回复丢失：交换机保持 PENDING（未接通不收费），账务已占用一段资金",
          r.status_code == 503 and sw["call_status"] == "PENDING"
          and a["held"] == 10 and a["charged_total"] == 0,
          f"http={r.status_code} held={a['held']}")

    # 重试同一 call_id：账务幂等，不重复占用；交换机正常接通
    r2 = confirm(c["call_id"])
    a = acct(acct_id)
    check("5b.2 重试同一呼叫幂等接通，只产生一段费用、占用不翻倍",
          r2.status_code == 200 and r2.json()["call_status"] == "CONNECTED"
          and a["charged_total"] == 10 and a["held"] == 0,
          f"charged={a['charged_total']} held={a['held']}")
    hangup(c["call_id"]).raise_for_status()


# ---------------------------------------------------------------- 场景六
# 重启核清：账务服务重启后占用与流水仍可核清；迟到回复不复活

def scenario_restart_ledger() -> dict:
    section("场景 6（重启前）：制造“回复丢失的已挂机电话” + “仍在通话中的电话”")
    acct_id = seed_and_bind("restart", ["13910000050", "13910000051"], "CarrierA",
                            price=10, recharge=200)
    # (a) 交换机已推进并挂机，但用量与挂机通知都丢失（账务停在 2 段、仍 ACTIVE）
    c = select("13910000050")
    confirm(c["call_id"]).raise_for_status()
    advance(c["call_id"], 61).raise_for_status()  # 2 段=20
    advance(c["call_id"], 125, simulate_lost_usage=True).raise_for_status()
    hangup(c["call_id"], simulate_lost_hangup=True).raise_for_status()
    pre = ledger_call(c["call_id"])
    check("6.1 重启前：交换机 HUNG_UP@125 秒；账务仍 ACTIVE、只扣到 2 段",
          switch_call(c["call_id"])["elapsed_seconds"] == 125
          and switch_call(c["call_id"])["call_status"] == "HUNG_UP"
          and pre["status"] == "ACTIVE" and pre["charged_amount"] == 20,
          f"ledger={pre['status']} amount={pre['charged_amount']}")

    # (b) 一通仍在进行中的电话（账务 ACTIVE，交换机 CONNECTED@120 秒=2 段）
    c2 = select("13910000051")
    confirm(c2["call_id"]).raise_for_status()
    advance(c2["call_id"], 120).raise_for_status()  # 2 段=20
    live = ledger_call(c2["call_id"])
    check("6.2 重启前还有一通仍在通话：交换机 CONNECTED@120、账务 ACTIVE 已扣 2 段",
          switch_call(c2["call_id"])["call_status"] == "CONNECTED"
          and live["status"] == "ACTIVE" and live["charged_amount"] == 20)
    return {"call_id": c["call_id"], "account_id": acct_id,
            "live_call_id": c2["call_id"]}


def scenario_restart_after(ctx: dict) -> None:
    call_id = ctx["call_id"]
    acct_id = ctx["account_id"]
    live_id = ctx["live_call_id"]
    # 重启后：已挂机那通账务仍活跃（未知不能被当成没发生）；在途那通继续可推进
    a = acct(acct_id)
    pre = ledger_call(call_id)
    check("6.3 重启后：占用与流水仍在（ACTIVE 通话的占用没被清零）",
          pre["status"] == "ACTIVE" and a["held"] >= 10,
          f"held={a['held']} status={pre['status']}")

    # 交换机侧核清补送：按真实 125 秒（3 段=30）结算并结束
    jpost(SWITCH + "/maintenance/sync-billing").raise_for_status()
    fin = ledger_call(call_id)
    a = acct(acct_id)
    check("6.4 重启后核清：按真实 125 秒=3 段=30 结算，释放占用，不重复扣",
          fin["status"] == "ENDED" and fin["charged_amount"] == 30,
          f"status={fin['status']} amount={fin['charged_amount']}")

    # 在途电话重启后继续推进到 240 秒（4 段=40），随后正常挂机
    r = advance(live_id, 240)
    mids = ledger_call(live_id)
    check("6.5 重启后第三服务链仍能继续推进在途电话：240 秒=4 段=40",
          r.status_code == 200 and mids["status"] == "ACTIVE"
          and mids["charged_blocks"] == 4 and mids["charged_amount"] == 40,
          f"blocks={mids['charged_blocks']} amount={mids['charged_amount']}")
    hangup(live_id).raise_for_status()
    a = acct(acct_id)
    check("6.6 挂机后占用归零、金额可核对",
          a["held"] == 0 and a["available"] == a["recharge_total"] - a["charged_total"],
          f"held={a['held']} available={a['available']}")

    # 迟到回复不得复活已结束通话
    late = jpost(LEDGER + "/calls/usage", {
        "call_id": call_id, "switch_seconds": 500, "report_id": "post-restart-late",
    }).json()
    fin2 = ledger_call(call_id)
    check("6.7 重启后迟到的用量/确认不复活已结束通话、不重复扣费",
          late.get("accepted") is False and fin2["status"] == "ENDED"
          and fin2["charged_amount"] == 30,
          f"amount={fin2['charged_amount']}")


# ---------------------------------------------------------------- 场景七
# 账务总账与充值核对

def scenario_reconciliation() -> None:
    section("场景 7：账户可用余额、未核清占用、逐通话费用、各运营商收入与充值总额核对")
    entries = httpx.get(LEDGER + "/wallet/entries").json()["entries"]
    recharged = sum(e["amount"] for e in entries if e["entry_type"] == "RECHARGE")
    charged = sum(e["amount"] for e in entries if e["entry_type"] == "CHARGE")
    s = summary()
    check("7.1 总账恒等式：Σ充值 - Σ扣费 - 占用 = 可用，且与流水一致",
          s["recharge_total"] == recharged and s["charged_total"] == charged
          and s["available_total"] == recharged - charged - s["held_total"]
          and s["available_total"] >= 0,
          f"recharge={recharged} charged={charged} held={s['held_total']} "
          f"available={s['available_total']}")
    # 汇总各账户可用余额，应等于总账可用
    account_ids = {e["account_id"] for e in entries}
    per_account_available = sum(acct(a)["available"] for a in account_ids)
    check("7.1b 各账户可用余额之和等于总账可用余额",
          per_account_available == s["available_total"],
          f"accounts_sum={per_account_available} summary={s['available_total']}")
    all_calls = httpx.get(LEDGER + "/calls").json()["calls"]
    sum_charged = sum(c["charged_amount"] for c in all_calls)
    check("7.2 逐通话费用之和等于总扣费",
          sum_charged == charged, f"calls_sum={sum_charged} charged={charged}")
    rev_sum = sum(r["revenue"] for r in s["carrier_revenue"])
    check("7.3 各运营商收入之和等于总扣费（收入只按每次通话冻结的运营商归属）",
          rev_sum == charged, f"revenue_sum={rev_sum} charged={charged}")


# ---------------------------------------------------------------- 主流程

def main() -> int:
    for base in (NUMBER, SWITCH, LEDGER):
        wait_healthy(base)
    if os.environ.get("DEMO_AFTER_RESTART") == "1":
        ctx = json.loads(os.environ["BILLING_RESTART_CONTEXT"])
        section("场景 6（续）：三服务重启后核清在途电话")
        scenario_restart_after(ctx)
        print(f"\n重启后检查项：{len(results)} 条，失败 {check.failed} 条")
        return 1 if check.failed else 0

    scenario_basic_metering()
    scenario_shared_balance()
    scenario_multi_block_stop()
    scenario_port_in_flight()
    scenario_message_faults()
    scenario_lost_authorize_reply()
    ctx = scenario_restart_ledger()
    scenario_reconciliation()

    print("\n" + "#" * 78)
    print("第一阶段完成。重启三个服务后运行 restart_services.sh 自动进入第二阶段")
    print("#" * 78)
    print(f"BILLING_RESTART_CONTEXT={json.dumps(ctx)}")
    print(f"\n重启前检查项：{len(results)} 条，失败 {check.failed} 条")
    return 1 if check.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
