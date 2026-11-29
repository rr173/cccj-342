"""客服排队与分派的端到端 HTTP 演练（可复跑）。

只用模拟坐席和已有的通话、账务服务；全部通过真实 HTTP 操作三个独立服务：
  号码管理 :8000 / 交换机 :8001 / 账务 :8002

覆盖要求：
  A. 跨队列争用同一坐席：坐席可加入多个队列，但全局同时最多处理一个邀请/通话；
  B. 邀请到期后的改派：模拟时钟推进 -> 邀请 EXPIRED -> 来电保留原排队顺序改派他人，
     且不再打扰到期未答的坐席；
  C. 接通结果暂未知时席位如何保留和释放：接受后回复丢失/授权暂不确定，席位不借出，
     核清/终结后席位释放，可再分派；
  D. 重启恢复：重启后可查询排队/接听结果、邀请及席位状态，并继续分派和核清未决接听。

用法（服务已由 ./run_services.sh 启动，需要干净的库）：
  .venv/bin/python tests/demo_contact_center.py
重启续跑：
  CC_AFTER_RESTART=1 CC_RESTART_CONTEXT='{...}' .venv/bin/python tests/demo_contact_center.py
"""
import json
import os
import time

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
    return httpx.post(base + path, json=payload or {}, timeout=15)


def get(base: str, path: str) -> httpx.Response:
    return httpx.get(base + path, timeout=15)


# ---------------------------------------------------------------- 基础数据

def prepare_account(tag: str, number: str, carrier: str, endpoint: str,
                    price: int, recharge: int) -> str:
    account_id = f"acct-cc-{tag}"
    post(LEDGER, "/accounts", {"account_id": account_id}).raise_for_status()
    post(NUMBER, "/admin/seed", {"numbers": [
        {"number": number, "owner": carrier, "endpoint": endpoint}]}).raise_for_status()
    post(LEDGER, "/subscribers/bind",
         {"account_id": account_id, "number": number}).raise_for_status()
    post(LEDGER, "/carriers/price",
         {"carrier": carrier, "price_per_block": price}).raise_for_status()
    post(LEDGER, "/subscribers/recharge", {
        "account_id": account_id, "recharge_id": f"rc-cc-{tag}",
        "amount": recharge}).raise_for_status()
    post(LEDGER, f"/accounts/{account_id}/enable").raise_for_status()
    return account_id


def select_via(number: str, *, direct_switch: bool) -> dict:
    """两条现有呼叫入口都适用：号码管理服务封装入口 与 交换机原入口。"""
    base = SWITCH if direct_switch else NUMBER
    r = post(base, "/calls/select", {"number": number})
    r.raise_for_status()
    return r.json()


def queue_call(call_id: str) -> dict:
    rows = get(SWITCH, "/contact-center/queue-calls").json()["calls"]
    return next(c for c in rows if c["call_id"] == call_id)


def invitation(inv_id: str) -> dict:
    return get(SWITCH, f"/contact-center/invitations/{inv_id}").json()


def agent(agent_id: str) -> dict:
    return get(SWITCH, f"/contact-center/agents/{agent_id}").json()


def dispatch_one() -> dict:
    return post(SWITCH, "/contact-center/dispatch", {}).json()


def accept(inv_id: str, **kw) -> httpx.Response:
    return post(SWITCH, f"/contact-center/invitations/{inv_id}/accept", kw)


def reject(inv_id: str, **kw) -> httpx.Response:
    return post(SWITCH, f"/contact-center/invitations/{inv_id}/reject", kw)


def clock(to_seconds: int) -> dict:
    return post(SWITCH, "/contact-center/clock/advance",
                {"to_seconds": to_seconds}).json()


def hangup(call_id: str) -> httpx.Response:
    return post(SWITCH, f"/calls/{call_id}/hangup")


# ---------------------------------------------------------------- 场景 0
# 入队规则：登记队列的接入点入队；未登记的沿用原接听；普通确认不能绕过坐席

def scenario_enqueue_basics() -> dict:
    section("场景 0：队列登记/入队规则；未登记接入点沿用原接听；普通确认不能绕过坐席")
    prepare_account("q1", "13920000001", "CarrierA", "ap-CC-1", price=10, recharge=100)
    prepare_account("q2", "13920000002", "CarrierA", "ap-CC-PLAIN", price=10, recharge=100)

    r = post(SWITCH, "/contact-center/queues",
             {"endpoint": "ap-CC-1", "invite_ttl_seconds": 30})
    check("0.1 接入点登记客服队列（邀请有效秒数 30）",
          r.status_code == 200 and r.json()["invite_ttl_seconds"] == 30, r.text)
    bad = post(SWITCH, "/contact-center/queues",
               {"endpoint": "ap-CC-1", "invite_ttl_seconds": 0})
    check("0.2 邀请有效秒数必须为正整数", bad.status_code == 422, str(bad.status_code))
    dup = post(SWITCH, "/contact-center/queues",
               {"endpoint": "ap-CC-1", "invite_ttl_seconds": 10})
    check("0.3 同一接入点重复登记被拒(409)", dup.status_code == 409)

    # 经号码管理服务入口（第一条现有呼叫入口）
    c1 = select_via("13920000001", direct_switch=False)
    check("0.4 命中已登记队列接入点的来电自动入队（经号码管理入口）",
          c1["queued"] is True and c1["queue_state"] == "QUEUED"
          and c1["endpoint"] == "ap-CC-1", str(c1))
    # 经交换机原入口（第二条现有呼叫入口）
    c2 = select_via("13920000002", direct_switch=True)
    check("0.5 未登记队列的接入点沿用原接听方式 queue_state=NONE（经交换机原入口）",
          c2.get("queued") is False and c2["queue_state"] == "NONE", str(c2))
    r = post(SWITCH, f"/calls/{c2['call_id']}/confirm", {"accept": True})
    check("0.6 未入队来电仍可走原确认接口直接接通",
          r.status_code == 200 and r.json()["call_status"] == "CONNECTED")
    hangup(c2["call_id"]).raise_for_status()

    # 普通确认接口不能绕过坐席接受
    r = post(SWITCH, f"/calls/{c1['call_id']}/confirm", {"accept": True})
    check("0.7 入队来电不能用普通确认接口绕过坐席接受(409)",
          r.status_code == 409 and r.json()["detail"]["error"] == "agent_accept_required",
          r.text)
    r = post(NUMBER, f"/calls/{c1['call_id']}/confirm", {"accept": True})
    check("0.8 经号码管理入口的普通确认同样不能绕过(409)", r.status_code == 409)
    return {"call_waiting": c1["call_id"]}


# ---------------------------------------------------------------- 场景 A
# 跨队列争用同一坐席 + 全局入队先后 + 坐席 ID 升序 + 拒绝保序改派

def scenario_cross_queue_contention() -> dict:
    section("场景 A：跨队列争用同一坐席；全局入队先后；坐席 ID 升序；拒绝后保序改派")
    prepare_account("a1", "13920000003", "CarrierA", "ap-CC-2", price=10, recharge=200)
    prepare_account("a2", "13920000004", "CarrierB", "ap-CC-3", price=10, recharge=200)
    post(LEDGER, "/carriers/price",
         {"carrier": "CarrierB", "price_per_block": 10}).raise_for_status()
    post(SWITCH, "/contact-center/queues",
         {"endpoint": "ap-CC-2", "invite_ttl_seconds": 30}).raise_for_status()
    post(SWITCH, "/contact-center/queues",
         {"endpoint": "ap-CC-3", "invite_ttl_seconds": 30}).raise_for_status()

    # ag-shared 同时加入两个队列；ag-only-b 只在第二个队列
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-shared", "queues": ["ap-CC-2", "ap-CC-3"]}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-only-b", "queues": ["ap-CC-3"]}).raise_for_status()

    # 两通来电先后入队（不同队列），记录全局顺序
    call_x = select_via("13920000003", direct_switch=True)  # ap-CC-2，较早
    call_y = select_via("13920000004", direct_switch=False)  # ap-CC-3，较晚
    seq_x, seq_y = call_x["enqueue_seq"], call_y["enqueue_seq"]
    check("A.1 两通来电取得递增的全局入队顺序",
          isinstance(seq_x, int) and seq_y == seq_x + 1, f"{seq_x} -> {seq_y}")

    d1 = dispatch_one()
    check("A.2 第一次分派按全局先后先处理较早来电，发给两个队列共有的 ag-shared",
          d1["count"] == 1 and d1["issued"][0]["call_id"] == call_x["call_id"]
          and d1["issued"][0]["agent_id"] == "ag-shared", str(d1))
    check("A.3 坐席席位已被占用（持有 RINGING 邀请）",
          agent("ag-shared")["available"] is False
          and agent("ag-shared")["seat"]["state"] == "RINGING")

    # 再次分派：较早队列已无等待来电，较晚队列的 call_y 只能选 ag-only-b
    # （ag-shared 全局忙，不能同时处理第二个邀请）
    d2 = dispatch_one()
    check("A.4 同一坐席全局同时最多一个邀请：call_y 改由另一队列的 ag-only-b 接听",
          d2["count"] == 1 and d2["issued"][0]["call_id"] == call_y["call_id"]
          and d2["issued"][0]["agent_id"] == "ag-only-b", str(d2))

    # 坐席 ID 升序：再上线一个排在 ag-only-b 前面的坐席，新来电应选 ID 更小者
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-aaa", "queues": ["ap-CC-3"]}).raise_for_status()
    call_z = select_via("13920000004", direct_switch=True)
    d3 = dispatch_one()
    check("A.5 多个坐席可接同一来电时按坐席 ID 升序选人（ag-aaa < ag-only-b）",
          d3["issued"][0]["call_id"] == call_z["call_id"]
          and d3["issued"][0]["agent_id"] == "ag-aaa", str(d3))

    # ag-aaa 拒绝：来电保留原排队顺序，且不再向 ag-aaa 发邀请
    inv_z = d3["issued"][0]["invitation_id"]
    rj = reject(inv_z, reason="busy with paperwork")
    check("A.6 坐席拒绝后来电回到 QUEUED 且 enqueue_seq 不变",
          rj.status_code == 200 and rj.json()["call"]["queue_state"] == "QUEUED"
          and rj.json()["call"]["enqueue_seq"] == call_z["enqueue_seq"], rj.text)
    check("A.7 拒绝记录可查、状态为 REJECTED", invitation(inv_z)["state"] == "REJECTED")
    # ag-only-b 此时仍在响 call_y：先把 call_y 接通并挂机，腾出该坐席
    accept(d2["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_y["call_id"]).raise_for_status()
    d4 = dispatch_one()
    check("A.8 再次分派跳过已拒绝的 ag-aaa，改派 ag-only-b",
          d4["issued"][0]["call_id"] == call_z["call_id"]
          and d4["issued"][0]["agent_id"] == "ag-only-b", str(d4))

    # 收尾：ag-shared 接受 call_x 并挂机，释放席位（接通路径在场景 C 细验）
    accept(d1["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_x["call_id"]).raise_for_status()
    accept(d4["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_z["call_id"]).raise_for_status()
    check("A.9 三通话务结束后坐席席位全部释放、重新可用",
          agent("ag-shared")["available"] is True
          and agent("ag-only-b")["available"] is True
          and agent("ag-aaa")["available"] is True)
    return {"seq_x": seq_x}


# ---------------------------------------------------------------- 场景 B
# 邀请到期改派：模拟时钟；到期不能接受；不打扰未答坐席；等待中挂机离队

def scenario_invitation_expiry() -> dict:
    section("场景 B：模拟时钟驱动邀请到期；到期改派；到达截止时刻不能接受；等待中挂机离队")
    prepare_account("b1", "13920000005", "CarrierA", "ap-CC-4", price=10, recharge=200)
    post(SWITCH, "/contact-center/queues",
         {"endpoint": "ap-CC-4", "invite_ttl_seconds": 30}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-exp-1", "queues": ["ap-CC-4"]}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-exp-2", "queues": ["ap-CC-4"]}).raise_for_status()

    call_e = select_via("13920000005", direct_switch=True)
    seq_before = call_e["enqueue_seq"]
    d = dispatch_one()
    inv1 = d["issued"][0]
    check("B.1 首个邀请按 ID 升序发给 ag-exp-1，30 秒后到期",
          inv1["agent_id"] == "ag-exp-1"
          and inv1["expires_clock"] == inv1["created_clock"] + 30, str(inv1))

    # 推进到截止时刻前一秒仍可接受的边界由「= 到期即拒」覆盖：直接推进到截止时刻
    adv = clock(30)
    check("B.2a 推进模拟时钟后到期邀请立即 EXPIRED",
          adv["expired_invitations"] == [inv1["invitation_id"]]
          and invitation(inv1["invitation_id"])["state"] == "EXPIRED", str(adv))
    qc_e = queue_call(call_e["call_id"])
    check("B.2b 到期后来电回到 QUEUED 且保留原排队顺序",
          qc_e["queue_state"] == "QUEUED" and qc_e["enqueue_seq"] == seq_before, str(qc_e))

    # 到达截止时刻即不能接受（迟到接受不能接通；时钟推进时已置 EXPIRED）
    late = accept(inv1["invitation_id"])
    check("B.3 到期邀请的迟到接受被拒(409)，不能替该邀请接通",
          late.status_code == 409
          and late.json()["detail"]["error"] in
          ("invitation_expired", "invitation_not_pending"), late.text)

    d2 = dispatch_one()
    check("B.4 改派给另一坐席 ag-exp-2，且不再打扰到期未答的 ag-exp-1",
          d2["issued"][0]["agent_id"] == "ag-exp-2"
          and d2["issued"][0]["call_id"] == call_e["call_id"], str(d2))
    check("B.5 到期未答坐席此刻空闲，可接别的来电",
          agent("ag-exp-1")["available"] is True)

    # 新来电进同一队列：ag-exp-1 仍可被邀请（到期只屏蔽本来电）。
    # 先把 call_e 接通挂断腾出 ag-exp-2，再让新来电由 ag-exp-1 响铃并正常办结。
    accept(d2["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_e["call_id"]).raise_for_status()
    call_f = select_via("13920000005", direct_switch=True)
    d3 = dispatch_one()
    check("B.6 新来电仍可邀请 ag-exp-1（到期屏蔽只针对原来电）",
          d3["issued"][0]["call_id"] == call_f["call_id"]
          and d3["issued"][0]["agent_id"] == "ag-exp-1", str(d3))
    accept(d3["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_f["call_id"]).raise_for_status()

    # 边界：新邀请在「到达截止时刻的那次接受」里被即时判到期（无需先分派触发）。
    # 当前时钟 30，新邀请 expires_clock=60；两个坐席此刻都空闲。
    call_b = select_via("13920000005", direct_switch=True)
    d_b = dispatch_one()
    inv_b = d_b["issued"][0]
    check("B.6b 边界演练来电已响铃，截止时刻为时钟 60",
          inv_b["call_id"] == call_b["call_id"]
          and inv_b["expires_clock"] == 60, str(d_b))
    clock(60)  # 推进到截止时刻；该邀请在接受请求里被即时判到期
    rb = accept(inv_b["invitation_id"])
    check("B.6c 到达截止时刻的接受即时判到期(409 invitation_expired)，即使未先触发分派",
          rb.status_code == 409
          and rb.json()["detail"]["error"] == "invitation_expired", rb.text)

    # 等待中的来电直接挂机离队（原有挂机入口）：让已回 QUEUED 的 call_b 再响铃后挂机。
    d4 = dispatch_one()
    inv_g = d4["issued"][0]
    r = hangup(call_b["call_id"])
    check("B.7 响铃中来电通过原挂机入口离队：不收费、邀请撤销、席位释放",
          r.status_code == 200 and r.json()["billed"] is False
          and invitation(inv_g["invitation_id"])["state"] == "REVOKED"
          and queue_call(call_b["call_id"])["queue_state"] == "CLOSED", r.text)
    check("B.8 等待/响铃/未接通均不收费：账务侧无该来电记录",
          get(LEDGER, f"/calls/{call_b['call_id']}").status_code == 404)
    return {}


# ---------------------------------------------------------------- 场景 C
# 接通结果暂未知：席位保留与释放；待核清不阻塞其他坐席；下线语义

def scenario_seat_hold_and_release() -> dict:
    section("场景 C：接受后结果未知时席位保留；核清/终结后释放；下线撤销未接受邀请")
    prepare_account("c1", "13920000006", "CarrierA", "ap-CC-5", price=10, recharge=300)
    post(SWITCH, "/contact-center/queues",
         {"endpoint": "ap-CC-5", "invite_ttl_seconds": 30}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-hold", "queues": ["ap-CC-5"]}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-peer", "queues": ["ap-CC-5"]}).raise_for_status()

    call_h = select_via("13920000006", direct_switch=True)
    inv_h = dispatch_one()["issued"][0]
    # 接受但「接入确认回复丢失」：交换机已 CONNECTED、账务已扣第一段，客户端收到 504
    r = accept(inv_h["invitation_id"], drop_billing_reply=True)
    check("C.1 接受后回复丢失返回 504，但邀请已 ACCEPTED、呼叫实际 CONNECTED",
          r.status_code == 504 and invitation(inv_h["invitation_id"])["state"] == "ACCEPTED"
          and get(SWITCH, f"/calls/{call_h['call_id']}").json()["call_status"] == "CONNECTED",
          r.text)
    check("C.2 结果未知期间席位绝不借出：ag-hold 不可用",
          agent("ag-hold")["available"] is False)

    # 另一通来电：ag-hold 不能接，ag-peer 正常接听（待核清不阻止其他空闲坐席）
    call_i = select_via("13920000006", direct_switch=True)
    d = dispatch_one()
    check("C.3 一通来电待核清不阻止其他空闲坐席：call_i 由 ag-peer 接听",
          d["issued"][0]["call_id"] == call_i["call_id"]
          and d["issued"][0]["agent_id"] == "ag-peer", str(d))
    accept(d["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_i["call_id"]).raise_for_status()

    # ag-hold 的电话正常挂机后席位释放
    hangup(call_h["call_id"]).raise_for_status()
    check("C.4 正常挂机结算后邀请收口 COMPLETED、席位释放可再分派",
          invitation(inv_h["invitation_id"])["state"] == "COMPLETED"
          and agent("ag-hold")["available"] is True)

    # 授权暂不确定（账务授权回复丢失）：呼叫保持 PENDING、席位保留，可幂等重试
    call_j = select_via("13920000006", direct_switch=True)
    inv_j = dispatch_one()["issued"][0]
    r = accept(inv_j["invitation_id"], simulate_lost_authorize_reply=True)
    body503 = r.json().get("detail", {})
    check("C.5 授权回复丢失：503 且邀请保持 ACCEPTED、呼叫保持 PENDING、席位保留",
          r.status_code == 503 and body503.get("seat_held") is True
          and invitation(inv_j["invitation_id"])["state"] == "ACCEPTED"
          and get(SWITCH, f"/calls/{call_j['call_id']}").json()["call_status"] == "PENDING",
          r.text)
    # 同一邀请幂等重试：账务按 call_id 幂等，这次接通
    r2 = accept(inv_j["invitation_id"])
    check("C.6 同一邀请重试幂等接通，不重复占用、席位仍归该坐席",
          r2.status_code == 200 and r2.json()["call"]["call_status"] == "CONNECTED"
          and r2.json()["invitation"]["state"] == "ACCEPTED")
    hangup(call_j["call_id"]).raise_for_status()
    check("C.7 挂机后席位释放", agent("ag-hold")["available"] is True)

    # 下线语义：撤销未接受邀请；已接受的继续处理；下线后不接新邀请
    call_k = select_via("13920000006", direct_switch=True)
    inv_k = dispatch_one()["issued"][0]  # ag-hold（ID 小且空闲）
    off = post(SWITCH, "/contact-center/agents/ag-hold/offline")
    check("C.8 坐席下线撤销其未接受的 RINGING 邀请，来电重新可分派",
          off.status_code == 200 and inv_k["invitation_id"] in off.json()["revoked_invitations"]
          and invitation(inv_k["invitation_id"])["state"] == "REVOKED"
          and queue_call(call_k["call_id"])["queue_state"] == "QUEUED", off.text)
    d2 = dispatch_one()
    check("C.9 下线坐席不接新邀请：来电改派在线的 ag-peer",
          d2["issued"][0]["agent_id"] == "ag-peer", str(d2))
    accept(d2["issued"][0]["invitation_id"]).raise_for_status()
    hangup(call_k["call_id"]).raise_for_status()

    # 已接受后下线：电话继续由该坐席处理到挂机
    call_l = select_via("13920000006", direct_switch=True)
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-hold", "queues": ["ap-CC-5"]}).raise_for_status()
    inv_l = dispatch_one()["issued"][0]
    accept(inv_l["invitation_id"]).raise_for_status()
    post(SWITCH, "/contact-center/agents/ag-hold/offline").raise_for_status()
    r = post(SWITCH, f"/calls/{call_l['call_id']}/advance", {"to_seconds": 61})
    check("C.10 已接受的来电在坐席下线后继续处理（可推进时间），直到挂机才收口",
          r.status_code == 200 and invitation(inv_l["invitation_id"])["state"] == "ACCEPTED")
    hangup(call_l["call_id"]).raise_for_status()
    check("C.11 通话结束后邀请 COMPLETED；下线坐席仍不会被分派",
          invitation(inv_l["invitation_id"])["state"] == "COMPLETED"
          and agent("ag-hold")["status"] == "OFFLINE")
    return {"pending_call": call_j["call_id"]}


# ---------------------------------------------------------------- 场景 D（重启前）
# 制造跨重启的未决状态：等待中来电 + 响铃中邀请 + 接通后待核清来电

def scenario_restart_before() -> dict:
    section("场景 D（重启前）：制造等待/响铃/待核清三种未决状态供重启后查询与续办")
    prepare_account("d1", "13920000007", "CarrierA", "ap-CC-6", price=10, recharge=300)
    post(SWITCH, "/contact-center/queues",
         {"endpoint": "ap-CC-6", "invite_ttl_seconds": 30}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-rb-1", "queues": ["ap-CC-6"]}).raise_for_status()
    post(SWITCH, "/contact-center/agents/online",
         {"agent_id": "ag-rb-2", "queues": ["ap-CC-6"]}).raise_for_status()

    # 三通入队先后：call_ringing 将响铃；call_pending 将接通后丢回复；call_waiting 纯等待
    call_ringing = select_via("13920000007", direct_switch=True)
    call_pending = select_via("13920000007", direct_switch=True)
    call_waiting = select_via("13920000007", direct_switch=True)
    inv_ring = dispatch_one()["issued"][0]     # 最早来电 -> ag-rb-1（RINGING）
    inv_pending = dispatch_one()["issued"][0]  # 次早来电 -> ag-rb-2
    accept(inv_pending["invitation_id"], drop_billing_reply=True)  # 待核清
    # 两个坐席都忙，第三通保持 QUEUED
    check("D.0 第三通在两坐席全忙时保持等待",
          queue_call(call_waiting["call_id"])["queue_state"] == "QUEUED")
    ctx = {
        "ringing_call": call_ringing["call_id"],
        "ringing_invitation": inv_ring["invitation_id"],
        "pending_call": call_pending["call_id"],
        "pending_invitation": inv_pending["invitation_id"],
        "waiting_call": call_waiting["call_id"],
        "endpoint": "ap-CC-6",
    }
    check("D.1 重启前并存 RINGING 与 ACCEPTED(待核清) 状态，排队结果可查询",
          invitation(inv_ring["invitation_id"])["state"] == "RINGING"
          and invitation(inv_pending["invitation_id"])["state"] == "ACCEPTED"
          and queue_call(call_ringing["call_id"])["queue_state"] == "RINGING"
          and queue_call(call_pending["call_id"])["queue_state"] == "ACCEPTED")
    print("\n" + "#" * 78)
    print("第一阶段完成，重启三服务后以 CC_AFTER_RESTART=1 续跑")
    print("#" * 78)
    print("CC_RESTART_CONTEXT=" + json.dumps(ctx))
    return ctx


# ---------------------------------------------------------------- 场景 D（重启后）

def scenario_restart_after(ctx: dict) -> None:
    section("场景 D（续）：重启后查询排队/邀请/席位，继续分派、接受与核清")
    # 1. 状态都还在
    qc = queue_call(ctx["ringing_call"])
    check("D.2 重启后响铃来电及其邀请仍可查询",
          qc["queue_state"] == "RINGING"
          and any(i["invitation_id"] == ctx["ringing_invitation"]
                  and i["state"] == "RINGING" for i in qc["invitations"]),
          str(qc))
    check("D.2b 重启后纯等待来电仍在队列中且保留原顺序",
          queue_call(ctx["waiting_call"])["queue_state"] == "QUEUED")
    pinv = invitation(ctx["pending_invitation"])
    pcall = get(SWITCH, f"/calls/{ctx['pending_call']}").json()
    check("D.3 重启后待核清接听仍 ACCEPTED、呼叫仍 CONNECTED、席位仍保留",
          pinv["state"] == "ACCEPTED" and pcall["call_status"] == "CONNECTED"
          and agent(pinv["agent_id"])["available"] is False, str(pinv))

    # 2. 模拟时钟与到期事实跨重启有效
    clock_before = get(SWITCH, "/contact-center/clock").json()["clock_now"]
    clock(clock_before + 31)
    check("D.4 重启后模拟时钟继续推进，重启前发出的邀请照常到期改派",
          invitation(ctx["ringing_invitation"])["state"] == "EXPIRED"
          and queue_call(ctx["ringing_call"])["queue_state"] == "QUEUED")
    # 按全局入队先后：最早的 ringing_call 只能改派 ag-rb-2，但 ag-rb-2 仍持有
    # 待核清来电（席位保留），因此按规跳过最早来电，先分派后面的 waiting_call。
    d = dispatch_one()
    check("D.5 最早来电暂无空闲坐席时跳过，先分派后面的等待来电（ag-rb-1 已试过）",
          d["count"] == 1 and d["issued"][0]["call_id"] == ctx["waiting_call"]
          and d["issued"][0]["agent_id"] == "ag-rb-1", str(d))
    accept(d["issued"][0]["invitation_id"]).raise_for_status()
    hangup(ctx["waiting_call"]).raise_for_status()

    # 待核清来电核清并挂机后，ag-rb-2 席位释放，最早来电随即可以改派接通
    post(SWITCH, f"/calls/{ctx['pending_call']}/sync-billing").raise_for_status()
    ledger = get(LEDGER, f"/calls/{ctx['pending_call']}").json()
    check("D.6 重启后核清未决接听：账务可查、已扣第一段、无重复扣费",
          ledger["status"] == "ACTIVE" and ledger["charged_amount"] == 10, str(ledger))
    hangup(ctx["pending_call"]).raise_for_status()
    check("D.7 待核清来电挂机后邀请 COMPLETED、席位释放",
          invitation(ctx["pending_invitation"])["state"] == "COMPLETED"
          and agent(pinv["agent_id"])["available"] is True)

    d2 = dispatch_one()
    check("D.5b 最早来电在坐席释放后改派给 ag-rb-2 并可接通",
          d2["count"] == 1 and d2["issued"][0]["call_id"] == ctx["ringing_call"]
          and d2["issued"][0]["agent_id"] == "ag-rb-2", str(d2))
    accept(d2["issued"][0]["invitation_id"]).raise_for_status()
    hangup(ctx["ringing_call"]).raise_for_status()

    # 4. 迟到/重复请求不能替另一个邀请接通，也不能复活已结束来电
    late = accept(ctx["pending_invitation"])
    check("D.8 已收口邀请的迟到接受被拒(409)，不复活来电、不替另一邀请接通",
          late.status_code == 409, late.text)
    gone = hangup(ctx["pending_call"])
    check("D.9 已结束来电的重复挂机幂等处理、不重复收费",
          gone.status_code == 200 and gone.json().get("idempotent") is True)


# ---------------------------------------------------------------- 主流程

def main() -> int:
    wait_healthy()
    if os.environ.get("CC_AFTER_RESTART") == "1":
        ctx = json.loads(os.environ["CC_RESTART_CONTEXT"])
        scenario_restart_after(ctx)
        print(f"\n重启后检查项：{len(results)} 条，失败 {check.failed} 条")
        return 1 if check.failed else 0

    scenario_enqueue_basics()
    scenario_cross_queue_contention()
    scenario_invitation_expiry()
    scenario_seat_hold_and_release()
    ctx = scenario_restart_before()
    print(f"\n重启前检查项：{len(results)} 条，失败 {check.failed} 条")
    # 供 run_cc_demo.py 抓取
    print("CC_RESTART_CONTEXT=" + json.dumps(ctx))
    return 1 if check.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
