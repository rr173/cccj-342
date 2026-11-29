"""号码回收（停用 → 隔离 → 再发放）的端到端 HTTP 演练（可复跑）。

三个独立服务仍各持自己的 SQLite、只通过真实 HTTP 通信：
  号码管理 :8000（号码归属 / 生命周期 / 操作编号幂等台账）
  交换机   :8001（共用模拟时钟 / 停用闸门 / 路由与分配镜像 / 两条呼叫入口）
  账务     :8002（每一期分配对应哪个账户 / 在途电话按哪一期分配扣费）

本演练重点：
  1. 停用生效前选路、还在排队/未首次申请扣费的电话：号码再发放后仍沿原流程接通，
     授权/扣费/结算按旧的账户办理；旧分配从未绑定账户的呼叫仍按未绑定处理；
  2. 停用生效到再发放生效之间，两条呼叫入口都不能为该号码新建呼叫；
     其他号码的呼叫完全不受影响；
  3. 可发放时间 = 停用生效的模拟秒 + 请求指定的正整数隔离秒数，到达该秒即可再发放；
  4. 再发放后新呼叫使用新账户，旧余额/在途占用/历史费用留在原账户；
     账户详情的当前绑定号码反映已生效的分配；
  5. 停用/再发放都带操作编号：重送同参返回原结果，改参 409；
  6. 两个新账户同时申请同一号码，至多一个成功；
  7. 号码有未决携转不能停用；停用/隔离/再发放中的号码不能发起携转；再发放后的号码仍可携转，
     携转不换账户；
  8. 某一步回复丢失/服务重启：操作可查询并由 settle 续办核清；核清期间不让新呼叫
     进入尚未配好账务的分配，也不因这一个号码阻塞其他号码。

用法（服务已由 ./run_services.sh 启动，需要干净的库）：
  .venv/bin/python -I tests/demo_number_recycle.py
重启续跑：
  RECYCLE_AFTER_RESTART=1 RECYCLE_RESTART_CONTEXT='{...}' \
      .venv/bin/python -I tests/demo_number_recycle.py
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


def wait_healthy() -> None:
    for base in (NUMBER, SWITCH, LEDGER):
        for _ in range(40):
            try:
                if httpx.get(base + "/health", timeout=2).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(0.5)
        else:
            raise RuntimeError(f"service not healthy: {base}")


def post(base: str, path: str, payload: dict | None = None) -> httpx.Response:
    return httpx.post(base + path, json=payload or {}, timeout=20)


def get(base: str, path: str) -> httpx.Response:
    return httpx.get(base + path, timeout=20)


def clock() -> int:
    return get(NUMBER, "/clock").json()["clock_now"]


def advance_clock(to_seconds: int) -> dict:
    r = post(NUMBER, "/clock/advance", {"to_seconds": to_seconds})
    r.raise_for_status()
    return r.json()


def account(account_id: str) -> dict:
    return get(LEDGER, f"/accounts/{account_id}").json()


def ledger_call(call_id: str) -> dict:
    return get(LEDGER, f"/calls/{call_id}").json()


def switch_call(call_id: str) -> dict:
    return get(SWITCH, f"/calls/{call_id}").json()


def select(number: str, *, direct_switch: bool = False) -> httpx.Response:
    base = SWITCH if direct_switch else NUMBER
    return post(base, "/calls/select", {"number": number})


def confirm(number_base: str, call_id: str) -> httpx.Response:
    return post(number_base, f"/calls/{call_id}/confirm", {"accept": True})


def make_account(tag: str, recharge: int = 500, enabled: bool = True) -> str:
    account_id = f"acct-rc-{tag}"
    post(LEDGER, "/accounts", {"account_id": account_id}).raise_for_status()
    post(LEDGER, "/subscribers/recharge", {
        "account_id": account_id, "recharge_id": f"rc-rc-{tag}",
        "amount": recharge}).raise_for_status()
    if enabled:
        post(LEDGER, f"/accounts/{account_id}/enable").raise_for_status()
    return account_id


def seed_number(number: str, carrier: str = "CarrierA",
                endpoint: str = "ap-RC-1") -> None:
    post(NUMBER, "/admin/seed", {"numbers": [
        {"number": number, "owner": carrier, "endpoint": endpoint}]}).raise_for_status()


_PRICES: dict[str, int] = {}


def set_price(carrier: str, price: int) -> None:
    # 同一运营商重复设置会保留价格历史；演练里只在价格变化时设置，避免副作用
    if _PRICES.get(carrier) == price:
        return
    _PRICES[carrier] = price
    post(LEDGER, "/carriers/price", {
        "carrier": carrier, "price_per_block": price}).raise_for_status()


def declare_allocation(number: str, allocation_id: str,
                       account_id: str | None) -> dict:
    r = post(NUMBER, f"/numbers/{number}/allocations", {
        "allocation_id": allocation_id, "account_id": account_id})
    r.raise_for_status()
    return r.json()


def deactivate(number: str, operation_id: str, allocation_id: str,
               effective_at_clock: int, quarantine_seconds: int,
               reason: str | None = None) -> httpx.Response:
    return post(NUMBER, f"/numbers/{number}/deactivate", {
        "operation_id": operation_id,
        "allocation_id": allocation_id,
        "effective_at_clock": effective_at_clock,
        "quarantine_seconds": quarantine_seconds,
        "reason": reason,
    })


def reissue(number: str, operation_id: str, allocation_id: str,
            new_account_id: str, **kw) -> httpx.Response:
    return post(NUMBER, f"/numbers/{number}/reissue", {
        "operation_id": operation_id,
        "allocation_id": allocation_id,
        "new_account_id": new_account_id,
        **kw,
    })


# ---------------------------------------------------------------- 场景 1
# 停用 → 隔离 → 再发放；在途电话跨再发放仍按旧账户

def scenario_in_flight_across_reissue() -> dict:
    section("场景 1：停用/隔离/再发放；停用前选路、再发放后才接通的电话扣在旧账户")
    num = "13930000001"
    seed_number(num)
    set_price("CarrierA", 10)
    old = make_account("s1-old")
    new = make_account("s1-new")
    post(LEDGER, "/subscribers/bind", {
        "account_id": old, "number": num}).raise_for_status()
    declare_allocation(num, "alloc-s1-old", old)

    # 停用前选择两通电话：一通稍后直接接通；一通一直排队到再发放后才接通
    before = select(num)
    check("1.1 停用前选路返回固化分配（旧账户）",
          before.status_code == 200 and before.json()["allocation_id"] == "alloc-s1-old",
          str(before.json().get("allocation_id")))
    pre_confirmed = select(num).json()
    confirm(NUMBER, pre_confirmed["call_id"]).raise_for_status()
    post(SWITCH, f"/calls/{pre_confirmed['call_id']}/hangup").raise_for_status()

    t0 = clock()
    r = deactivate(num, "op-s1-deact", "alloc-s1-old", t0, 60)
    body = r.json()
    check("1.2 停用立即生效；可发放时间 = 生效秒 + 隔离秒数",
          r.status_code == 200 and body["effective_clock"] == t0
          and body["reissue_at_clock"] == t0 + 60
          and body["quarantine_seconds"] == 60,
          f"reissue_at={body.get('reissue_at_clock')}")

    # 停用生效到再发放生效之间：两条入口都拒绝为该号码新建呼叫
    via_number = select(num)
    via_switch = select(num, direct_switch=True)
    check("1.3 隔离期间两条呼叫入口都不能为该号码新建呼叫（409）",
          via_number.status_code == 409 and via_switch.status_code == 409,
          f"number={via_number.status_code} switch={via_switch.status_code}")
    check("1.3b 拒绝原因是号码不在服务中（不是别的错误）",
          via_number.json()["detail"]["error"] == "number_not_in_service")

    # 隔离期间再发放太早 -> 409
    early = reissue(num, "op-s1-early", "alloc-s1-new", new)
    check("1.4 隔离未满时拒绝再发放，并给出可发放时间",
          early.status_code == 409
          and early.json()["detail"]["error"] == "number_still_quarantined"
          and early.json()["detail"]["reissue_at_clock"] == t0 + 60,
          early.text[:160])

    # 另一个号码不受影响：隔离期间照常选择、接通、计费
    other = "13930000002"
    seed_number(other)
    other_acct = make_account("s1-other")
    post(LEDGER, "/subscribers/bind", {
        "account_id": other_acct, "number": other}).raise_for_status()
    oc = select(other, direct_switch=True)
    oc_body = oc.json()
    oc_conf = confirm(SWITCH, oc_body["call_id"]) if oc.status_code == 200 else None
    check("1.5 隔离期间其他号码的呼叫完全不受影响（可选择、可接通）",
          oc.status_code == 200 and oc_conf is not None
          and oc_conf.status_code == 200
          and ledger_call(oc_body["call_id"])["charged_amount"] == 10,
          f"select={oc.status_code}")
    get(SWITCH, f"/calls/{oc_body['call_id']}").status_code == 200

    # 推进到可发放那一秒，再发放
    advance_clock(t0 + 59)
    still_early = reissue(num, "op-s1-early-2", "alloc-s1-new", new)
    check("1.6 可发放前一秒仍拒绝再发放",
          still_early.status_code == 409 and still_early.json()["detail"][
              "remaining_seconds"] == 1,
          still_early.text[:160])
    advance_clock(t0 + 60)
    done = reissue(num, "op-s1-reissue", "alloc-s1-new", new)
    done_body = done.json()
    check("1.7 到达可发放那一秒即可再发放给同一运营商的另一个已有账户",
          done.status_code == 200 and done_body["state"] == "REISSUED"
          and done_body["new_allocation_id"] == "alloc-s1-new"
          and done_body["new_account_id"] == new,
          done.text[:200])

    # 再发放后新呼叫走新账户
    fresh = select(num)
    check("1.8 再发放后的新呼叫使用新分配/新账户",
          fresh.status_code == 200
          and fresh.json()["allocation_id"] == "alloc-s1-new")
    fresh_conf = confirm(NUMBER, fresh.json()["call_id"])
    check("1.9 新呼叫接通扣费在新账户",
          fresh_conf.status_code == 200
          and ledger_call(fresh.json()["call_id"])["account_id"] == new
          and ledger_call(fresh.json()["call_id"])["charged_amount"] == 10)

    # 关键：停用前选路、再发放后才接通的电话仍按旧账户
    late = confirm(NUMBER, before.json()["call_id"])
    late_ledger = ledger_call(before.json()["call_id"])
    check("1.10 停用前选路、再发放后才接通的电话仍按旧账户授权/扣费",
          late.status_code == 200 and late.json()["call_status"] == "CONNECTED"
          and late_ledger["account_id"] == old
          and late_ledger["allocation_id"] == "alloc-s1-old"
          and late_ledger["charged_amount"] == 10,
          f"account={late_ledger.get('account_id')}")

    # 继续推进并挂机：结算也在旧账户
    post(SWITCH, f"/calls/{before.json()['call_id']}/advance",
         {"to_seconds": 120}).raise_for_status()
    post(SWITCH, f"/calls/{before.json()['call_id']}/hangup").raise_for_status()
    settled = ledger_call(before.json()["call_id"])
    check("1.11 这通电话的后续用量与结算仍按旧账户（120 秒=2 段）",
          settled["status"] == "ENDED" and settled["charged_amount"] == 20,
          f"status={settled['status']} amount={settled['charged_amount']}")

    old_acct = account(old)
    new_acct = account(new)
    # 旧账户费用 = 停用前那通（接通即一段，挂机前已付 1 段=10）
    #            + 跨再发放的在途电话（2 段=20）；新账户只承担再发放后的新呼叫（10）。
    check("1.12 旧账户留下历史费用、余额未转给新账户；新账户只承担新呼叫",
          old_acct["charged_total"] == 30
          and old_acct["numbers"] == []
          and new_acct["charged_total"] == 10
          and num in new_acct["numbers"],
          f"old charged={old_acct['charged_total']} new charged={new_acct['charged_total']}")
    old_allocs = get(LEDGER, f"/numbers/{num}/allocations").json()
    check("1.13 账户详情的当前绑定号码反映已生效的分配；旧分配留在历史里",
          num in new_acct["numbers"] and num not in old_acct["numbers"]
          and [a["allocation_id"] for a in old_allocs["allocations"]]
          == ["alloc-s1-old", "alloc-s1-new"]
          and old_allocs["current_allocation"]["account_id"] == new)
    print("\n--- 结论：同一号码停用后再发放，核对“再发放前选路、再发放后才接通”的电话 ---")
    print(f"  号码 {num}：再发放前选路的在途电话 {before.json()['call_id']}")
    print(f"    接通的账务账户 = {late_ledger['account_id']}（旧账户），"
          f"分配 = {late_ledger['allocation_id']}，最终扣费 = {settled['charged_amount']}")
    new_fresh = ledger_call(fresh.json()["call_id"])
    print(f"  再发放后新呼叫 {fresh.json()['call_id']}")
    print(f"    接通的账务账户 = {new_fresh['account_id']}（新账户），"
          f"分配 = {new_fresh['allocation_id']}，扣费 = {new_fresh['charged_amount']}")
    print(f"  旧账户 charged_total={old_acct['charged_total']}，"
          f"新账户 charged_total={new_acct['charged_total']}\n")
    return {"number": num, "old": old, "new": new,
            "late_call": before.json()["call_id"]}


# ---------------------------------------------------------------- 场景 2
# 旧分配从未绑定账户：即使号码再发放，这通电话仍按未绑定处理

def scenario_old_allocation_unbound() -> None:
    section("场景 2：旧分配从未绑定账户 —— 再发放后这通在途电话仍按未绑定处理")
    num = "13930000011"
    seed_number(num, endpoint="ap-RC-2")
    set_price("CarrierA", 10)
    new = make_account("s2-new")
    declare_allocation(num, "alloc-s2-old", None)  # 旧分配没有账户

    queued = select(num).json()
    t = clock()
    deactivate(num, "op-s2-deact", "alloc-s2-old", t, 10).raise_for_status()
    advance_clock(t + 10)
    reissue(num, "op-s2-reissue", "alloc-s2-new", new).raise_for_status()

    conf = confirm(NUMBER, queued["call_id"])
    check("2.1 旧分配从未绑定账户：再发放后该在途电话仍按未绑定处理（不计费、照常放行）",
          conf.status_code == 200 and conf.json()["billed"] is False
          and conf.json()["billing_status"] == "UNBILLED",
          str(conf.json().get("billing_status")))
    check("2.2 该电话在账务侧没有账户记录、也没有任何扣费",
          get(LEDGER, f"/calls/{queued['call_id']}").status_code == 404
          and account(new)["charged_total"] == 0,
          "ledger has no call")
    post(SWITCH, f"/calls/{queued['call_id']}/advance",
         {"to_seconds": 300}).raise_for_status()
    post(SWITCH, f"/calls/{queued['call_id']}/hangup").raise_for_status()
    check("2.3 该电话推进/挂机也不产生费用，不影响新账户",
          account(new)["charged_total"] == 0)

    # 再发放后的新呼叫正常按新账户计费
    fresh = select(num).json()
    confirm(NUMBER, fresh["call_id"]).raise_for_status()
    check("2.4 再发放后的新呼叫正常扣在新账户",
          ledger_call(fresh["call_id"])["account_id"] == new
          and ledger_call(fresh["call_id"])["charged_amount"] == 10)
    post(SWITCH, f"/calls/{fresh['call_id']}/hangup").raise_for_status()


# ---------------------------------------------------------------- 场景 3
# 操作编号幂等、重复回收再发放、携转约束

def scenario_operations_and_porting() -> None:
    section("场景 3：操作编号幂等/冲突；同一号码反复回收再发放；携转约束与携转不换账户")
    num = "13930000021"
    seed_number(num, endpoint="ap-RC-3")
    set_price("CarrierA", 10)
    set_price("CarrierB", 25)
    a1 = make_account("s3-a1")
    a2 = make_account("s3-a2")
    a3 = make_account("s3-a3")
    post(LEDGER, "/subscribers/bind", {
        "account_id": a1, "number": num}).raise_for_status()
    declare_allocation(num, "alloc-s3-a1", a1)

    t = clock()
    first = deactivate(num, "op-s3-d1", "alloc-s3-a1", t, 5).json()
    replay = deactivate(num, "op-s3-d1", "alloc-s3-a1", t, 5)
    conflict = deactivate(num, "op-s3-d1", "alloc-s3-a1", t, 99)
    check("3.1 停用重送同参返回原结果（replay），改隔离秒数 409",
          replay.status_code == 200 and replay.json()["replay"] is True
          and replay.json()["reissue_at_clock"] == first["reissue_at_clock"]
          and conflict.status_code == 409,
          f"replay={replay.status_code} conflict={conflict.status_code}")

    advance_clock(t + 5)
    r1 = reissue(num, "op-s3-r1", "alloc-s3-a2", a2)
    r1_replay = reissue(num, "op-s3-r1", "alloc-s3-a2", a2)
    r1_conflict = reissue(num, "op-s3-r1", "alloc-s3-a2", a3)
    check("3.2 再发放重送同参返回原结果，改新账户 409",
          r1.status_code == 200 and r1_replay.json()["replay"] is True
          and r1_conflict.status_code == 409,
          f"{r1_replay.status_code}/{r1_conflict.status_code}")
    check("3.3 操作可按编号查询，重送结果与首次一致",
          get(NUMBER, "/operations/op-s3-r1").json()["state"] == "REISSUED"
          and get(NUMBER, "/operations/op-s3-r1").json()["new_account_id"] == a2)

    # 同号码再回收一次 -> 再发放给 A3（反复回收再发放）
    t2 = clock()
    d2 = deactivate(num, "op-s3-d2", "alloc-s3-a2", t2, 5)
    check("3.4 同一号码可以再次回收（反复回收再发放）", d2.status_code == 200)
    # 停用/隔离中的号码不能发起携转
    port_blocked = post(NUMBER, "/port-requests", {
        "numbers": [num], "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-3"})
    check("3.5 停用/隔离中的号码不能发起携转（409）",
          port_blocked.status_code == 409
          and port_blocked.json()["detail"]["error"] == "number_in_lifecycle",
          port_blocked.text[:160])
    advance_clock(t2 + 5)
    r2 = reissue(num, "op-s3-r2", "alloc-s3-a3", a3)
    check("3.6 第二次再发放给第三个账户",
          r2.status_code == 200 and r2.json()["new_account_id"] == a3)

    # 再发放后的号码仍可携转；携转不换账户
    post(NUMBER, "/endpoints/prepare", {
        "numbers": [num], "carrier": "CarrierB", "endpoint": "ap-B-3"}).raise_for_status()
    pr = post(NUMBER, "/port-requests", {
        "numbers": [num], "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-3"})
    pr_body = pr.json()
    post(SWITCH, f"/switches/{pr_body['switch_id']}/execute",
         {"outcome": "succeed"}).raise_for_status()
    rec = post(NUMBER, f"/port-requests/{pr_body['port_id']}/reconcile", {})
    check("3.7 再发放后的号码仍可携转",
          pr.status_code == 200 and rec.json()["status"] == "SWITCH_SUCCEEDED",
          rec.text[:160])
    check("3.8 携转不换账户：号码仍绑在再发放的新账户",
          num in account(a3)["numbers"] and get(
              LEDGER, f"/numbers/{num}/allocations").json()[
              "current_allocation"]["account_id"] == a3)
    c = select(num).json()
    check("3.9 携转后新呼叫按新运营商选路，账户不变",
          c["carrier"] == "CarrierB")
    confirm(NUMBER, c["call_id"]).raise_for_status()
    lc = ledger_call(c["call_id"])
    check("3.10 携转后的呼叫仍扣在新账户，单价按新运营商",
          lc["account_id"] == a3 and lc["carrier"] == "CarrierB"
          and lc["charged_amount"] == 25,
          f"account={lc['account_id']} price={lc['price_per_block']}")
    post(SWITCH, f"/calls/{c['call_id']}/hangup").raise_for_status()

    # 有未决携转时不能停用
    num2 = "13930000022"
    seed_number(num2, endpoint="ap-RC-3b")
    a4 = make_account("s3-a4")
    post(LEDGER, "/subscribers/bind", {
        "account_id": a4, "number": num2}).raise_for_status()
    declare_allocation(num2, "alloc-s3-a4", a4)
    post(NUMBER, "/endpoints/prepare", {
        "numbers": [num2], "carrier": "CarrierB", "endpoint": "ap-B-3b"}).raise_for_status()
    pending = post(NUMBER, "/port-requests", {
        "numbers": [num2], "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-3b"}).json()
    blocked = deactivate(num2, "op-s3-d3", "alloc-s3-a4", clock(), 30)
    check("3.11 号码有未决携转时不能停用（409）",
          blocked.status_code == 409
          and blocked.json()["detail"]["error"] == "number_has_pending_port",
          blocked.text[:160])
    # 收尾：让这个未决携转正常完成，避免影响重启阶段
    post(SWITCH, f"/switches/{pending['switch_id']}/execute",
         {"outcome": "succeed"}).raise_for_status()
    post(NUMBER, f"/port-requests/{pending['port_id']}/reconcile", {}).raise_for_status()


# ---------------------------------------------------------------- 场景 4
# 并发：两个新账户同时申请同一号码，至多一个成功

def scenario_concurrent_reissue() -> None:
    section("场景 4：两个新账户同时申请同一号码，至多一个成功")
    num = "13930000031"
    seed_number(num, endpoint="ap-RC-4")
    old = make_account("s4-old")
    n1 = make_account("s4-n1")
    n2 = make_account("s4-n2")
    post(LEDGER, "/subscribers/bind", {
        "account_id": old, "number": num}).raise_for_status()
    declare_allocation(num, "alloc-s4-old", old)
    t = clock()
    deactivate(num, "op-s4-d", "alloc-s4-old", t, 5).raise_for_status()
    advance_clock(t + 5)

    def try_reissue(acct: str, alloc: str) -> httpx.Response:
        return reissue(num, f"op-s4-{acct}", alloc, acct)

    with ThreadPoolExecutor(max_workers=2) as pool:
        rs = [f.result() for f in [
            pool.submit(try_reissue, n1, "alloc-s4-n1"),
            pool.submit(try_reissue, n2, "alloc-s4-n2"),
        ]]
    winners = [r for r in rs if r.status_code == 200]
    losers = [r for r in rs if r.status_code != 200]
    current = get(LEDGER, f"/numbers/{num}/allocations").json()["current_allocation"]
    check("4.1 并发再发放：恰好一个成功，另一个被拒且不留后手",
          len(winners) == 1 and len(losers) == 1
          and current["account_id"] == winners[0].json()["new_account_id"],
          f"winners={len(winners)} losers={len(losers)}")
    check("4.2 当前分配只指向那一个胜出的新账户（恰好一个已生效分配）",
          current["allocation_id"] == winners[0].json()["new_allocation_id"]
          and current["account_id"] == winners[0].json()["new_account_id"])
    fresh = select(num).json()
    check("4.3 号码之后的新呼叫使用胜出账户的分配",
          fresh["allocation_id"] == current["allocation_id"])
    confirm(NUMBER, fresh["call_id"]).raise_for_status()
    post(SWITCH, f"/calls/{fresh['call_id']}/hangup").raise_for_status()


# ---------------------------------------------------------------- 场景 5
# 结果未知 / 重启：查询 + settle 续办；核清期间不能错配账户，也不阻塞其他号码

def scenario_unknown_and_restart_before() -> dict:
    section("场景 5（重启前）：再发放结果未知（交换机一步回复丢失）+ 一通在途电话")
    num = "13930000041"
    seed_number(num, endpoint="ap-RC-5")
    set_price("CarrierA", 10)
    old = make_account("s5-old")
    new = make_account("s5-new")
    post(LEDGER, "/subscribers/bind", {
        "account_id": old, "number": num}).raise_for_status()
    declare_allocation(num, "alloc-s5-old", old)

    in_flight = select(num).json()           # 停用前选路，尚未接通
    t = clock()
    deactivate(num, "op-s5-d", "alloc-s5-old", t, 5).raise_for_status()
    advance_clock(t + 5)

    # 交换机抬闸这一步「结果未知」：账务新分配已配好，但交换机闸门状态待核清
    unknown = reissue(num, "op-s5-r", "alloc-s5-new", new, inject_failure="switch")
    op = get(NUMBER, "/operations/op-s5-r").json()
    check("5.1 再发放一步结果未知：操作可查询为未决，不是失败也不是完成",
          unknown.status_code == 502
          and op["operation_state"] == "REISSUE_PENDING"
          and op["state"] == "REISSUE_PENDING",
          f"http={unknown.status_code} state={op.get('operation_state')}")
    check("5.2 核清前闸门未确认：这个号码的新呼叫仍被拒绝（不会错配账户）",
          select(num).status_code == 409 and select(
              num, direct_switch=True).status_code == 409)
    # 核清期间不让这一个号码阻塞别的号码
    other = "13930000042"
    seed_number(other, endpoint="ap-RC-5b")
    oc = select(other, direct_switch=True)
    check("5.3 核清期间其他号码的呼叫不受阻塞",
          oc.status_code == 200, f"select={oc.status_code}")

    # 留到重启后 settle
    print("\n" + "#" * 78)
    print("第一阶段完成，重启三服务后以 RECYCLE_AFTER_RESTART=1 续跑")
    print("#" * 78)
    return {
        "number": num,
        "op": "op-s5-r",
        "old": old,
        "new": new,
        "in_flight_call": in_flight["call_id"],
        "other_call": oc.json()["call_id"],
    }


# ---------------------------------------------------------------- 场景 5（重启后）

def scenario_restart_after(ctx: dict) -> None:
    section("场景 5（续）：重启后查询未决操作、settle 续办核清")
    num = ctx["number"]
    op = get(NUMBER, f"/operations/{ctx['op']}")
    check("5.4 重启后未决操作仍可查询（操作台账随号码库持久化）",
          op.status_code == 200
          and op.json()["operation_state"] == "REISSUE_PENDING",
          str(op.status_code))
    lc = get(NUMBER, f"/numbers/{num}/lifecycle").json()
    check("5.5 重启后号码生命周期与隔离事实仍在，新呼叫仍被拒绝",
          lc["active"] is not None
          and select(num).status_code == 409)
    other_before = switch_call(ctx["other_call"])["call_status"]
    other_conf = confirm(SWITCH, ctx["other_call"])
    check("5.6 重启后其他号码照常可接通（未决操作没有阻塞全局）",
          other_before == "PENDING" and other_conf.status_code == 200
          and other_conf.json()["call_status"] == "CONNECTED")

    settle = post(NUMBER, f"/operations/{ctx['op']}/settle")
    check("5.7 settle 续办核清成功（幂等推进，不重复抬闸）",
          settle.status_code == 200 and settle.json()["settled"] is True,
          settle.text[:160])
    op2 = get(NUMBER, "/operations/" + ctx["op"]).json()
    check("5.8 核清后操作收口为 REISSUED，可发放事实确凿",
          op2["state"] == "REISSUED")
    check("5.9 核清后号码恢复服务，新呼叫使用新账户的分配",
          select(num).json()["allocation_id"] == "alloc-s5-new")

    # 停用前选路的在途电话仍按旧账户
    conf = confirm(NUMBER, ctx["in_flight_call"])
    check("5.10 跨重启 + 跨再发放的在途电话仍按旧账户接通扣费",
          conf.status_code == 200
          and ledger_call(ctx["in_flight_call"])["account_id"] == ctx["old"]
          and ledger_call(ctx["in_flight_call"])["charged_amount"] == 10,
          str(ledger_call(ctx["in_flight_call"]).get("account_id")))
    post(SWITCH, f"/calls/{ctx['in_flight_call']}/hangup").raise_for_status()
    post(SWITCH, f"/calls/{ctx['other_call']}/hangup").raise_for_status()
    check("5.11 旧账户留下这通电话的费用，新账户的当前绑定号码已更新",
          account(ctx["old"])["charged_total"] == 10
          and num in account(ctx["new"])["numbers"])


# ---------------------------------------------------------------- 主流程

def main() -> int:
    wait_healthy()
    if os.environ.get("RECYCLE_AFTER_RESTART") == "1":
        ctx = json.loads(os.environ["RECYCLE_RESTART_CONTEXT"])
        scenario_restart_after(ctx)
        print(f"\n重启后检查项：{len(results)} 条，失败 {check.failed} 条")
        return 1 if check.failed else 0

    scenario_in_flight_across_reissue()
    scenario_old_allocation_unbound()
    scenario_operations_and_porting()
    scenario_concurrent_reissue()
    ctx = scenario_unknown_and_restart_before()
    print(f"\n重启前检查项：{len(results)} 条，失败 {check.failed} 条")
    print("RECYCLE_RESTART_CONTEXT=" + json.dumps(ctx))
    return 1 if check.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
