"""端到端演练：号码携转路由服务 + 独立交换机模拟器。

覆盖纪律：
1. 整批携转全成/全败，切换 ID 可永久查询，超时（EXECUTING）不等于失败；
2. 取消意向不能倒写归属：没切则撤销，已切则保留成功携转；
3. 未核清期间旧方不能再发起携转、新方接入点不能撤；
4. 呼叫选择固化代次：切换前的呼叫只向旧接入点确认，切换后的只去新接入点；
   已选未接入/已接通呼叫持续占用旧接入点，直到失败或挂机；
5. 切换中持续接收呼叫，结果未知时只采信交换机权威选择；
6. 成功后可再次携转；旧申请的延迟回复不得改写后一次归属；
7. 两个服务分别重启后仍能核清；数据库更新不等于交换机已切换。

用法：先 ./run_services.sh，再 .venv/bin/python tests/demo_scenario.py
"""
import json
import time
from concurrent.futures import ThreadPoolExecutor

import httpx

NUMBER = "http://127.0.0.1:8000"
SWITCH = "http://127.0.0.1:8001"

PASS, FAIL = "PASS", "FAIL"
results: list[tuple[str, bool, str]] = []


def check(name: str, cond: bool, detail: str = "") -> None:
    results.append((name, bool(cond), detail))
    print(f"[{PASS if cond else FAIL}] {name}" + (f" -- {detail}" if detail else ""))
    if not cond:
        check.failed += 1
check.failed = 0


def wait_healthy() -> None:
    for base in (NUMBER, SWITCH):
        for _ in range(40):
            try:
                if httpx.get(base + "/health", timeout=2).status_code == 200:
                    break
            except httpx.HTTPError:
                pass
            time.sleep(0.5)
        else:
            raise RuntimeError(f"service not healthy: {base}")


def section(title: str) -> None:
    print("\n" + "=" * 78 + f"\n{title}\n" + "=" * 78)


# ---------------------------------------------------------------- 场景一

def scenario_1_full_success_with_calls() -> None:
    section("场景 1：整批携转成功；切换前后的延迟接入；旧接入点被呼叫占用到挂机")
    nums = ["13900000001", "13900000002", "13900000003"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums
    ]}).raise_for_status()

    # 切换前选择两个呼叫：一个稍后接通，一个保持 PENDING
    c1 = httpx.post(NUMBER + "/calls/select", json={"number": nums[0]}).json()
    c2 = httpx.post(NUMBER + "/calls/select", json={"number": nums[1]}).json()
    check("1.1 选择返回唯一呼叫ID与代次0",
          c1["call_id"] != c2["call_id"] and c1["generation"] == 0 and c1["endpoint"] == "ap-A-1",
          f"{c1['call_id']}, gen={c1['generation']}")

    # 新运营商先为整批准备接入点，再申请
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums, "carrier": "CarrierB", "endpoint": "ap-B-9"
    }).raise_for_status()
    pr = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-9"
    }).json()
    port_id, switch_id = pr["port_id"], pr["switch_id"]
    check("1.2 提交后本地状态为 SWITCHING，归属仍是旧方",
          pr["status"] == "SWITCHING" and
          httpx.get(f"{NUMBER}/numbers/{nums[0]}").json()["owner"] == "CarrierA",
          "数据库已登记但交换机尚未执行，归属不得变化")

    # 切换执行期间仍可持续接收呼叫（权威选择仍是旧路由，标记 switch_pending）
    c_mid = httpx.post(NUMBER + "/calls/select", json={"number": nums[2]}).json()
    check("1.3 切换结果未知时，交换机仍给出权威旧路由而非臆测的新路由",
          c_mid["endpoint"] == "ap-A-1" and c_mid["switch_pending"] == switch_id,
          f"switch_pending={c_mid['switch_pending']}")

    # 未核清期间：旧方不能发起另一份携转；新方接入点不能撤
    r_dup = httpx.post(NUMBER + "/port-requests", json={
        "numbers": [nums[0]], "carrier_from": "CarrierA", "carrier_to": "CarrierC",
        "endpoint": "ap-C-x"
    })
    r_ret = httpx.post(NUMBER + "/endpoints/ap-B-9/retire")
    check("1.4 未核清期间禁止重复携转(409)与接入点退役(409)",
          r_dup.status_code == 409 and r_ret.status_code == 409,
          f"{r_dup.status_code}/{r_ret.status_code}")

    # 交换机执行整批切换（全成）
    done = httpx.post(f"{SWITCH}/switches/{switch_id}/execute",
                      json={"outcome": "succeed"}).json()
    check("1.5 交换机整批原子切换成功并推进到新一代次",
          done["status"] == "SUCCEEDED" and done["generation"] == 1,
          f"gen={done['generation']}")
    # 关键纪律：交换机已切，但管理服务在核清前归属不动
    check("1.6 交换机已切不等于本地归属已改：核清前 owner 仍为 CarrierA",
          httpx.get(f"{NUMBER}/numbers/{nums[0]}").json()["owner"] == "CarrierA")

    # 切换前选择的呼叫，延迟确认仍只走旧接入点（确认接口不重查归属）
    conf1 = httpx.post(f"{NUMBER}/calls/{c1['call_id']}/confirm",
                       json={"accept": True}).json()
    check("1.7 切换前选择的呼叫延迟接通，仍确认到旧接入点 ap-A-1",
          conf1["endpoint"] == "ap-A-1" and conf1["call_status"] == "CONNECTED"
          and conf1["generation"] == 0)

    # 核清
    rec = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
    owners = {httpx.get(f"{NUMBER}/numbers/{n}").json()["owner"] for n in nums}
    check("1.8 核清成功后整批归属改为 CarrierB，取消意向未介入",
          rec["status"] == "SWITCH_SUCCEEDED" and owners == {"CarrierB"}, str(owners))

    # 切换后选择的呼叫只去新接入点
    c3 = httpx.post(NUMBER + "/calls/select", json={"number": nums[0]}).json()
    check("1.9 切换后选择的呼叫走新接入点 ap-B-9、代次1",
          c3["endpoint"] == "ap-B-9" and c3["generation"] == 1)
    httpx.post(f"{NUMBER}/calls/{c3['call_id']}/confirm", json={"accept": True}).raise_for_status()

    # 旧接入点退役：仍被 PENDING(c2) 与 CONNECTED(c1) 占用，必须拒绝
    r = httpx.post(NUMBER + "/endpoints/ap-A-1/retire")
    check("1.10 旧接入点被已选未接入/已接通呼叫占用，不可退役",
          r.status_code == 409, r.json().get("detail", ""))

    # c2 明确失败、c1 挂机后旧接入点才可退役；
    # c_mid（切换执行期间选择、同样固化在旧接入点）也必须先终结
    httpx.post(f"{NUMBER}/calls/{c2['call_id']}/confirm",
               json={"accept": False, "reason": "no answer"}).raise_for_status()
    httpx.post(f"{NUMBER}/calls/{c_mid['call_id']}/confirm",
               json={"accept": False, "reason": "user busy"}).raise_for_status()
    httpx.post(f"{NUMBER}/calls/{c1['call_id']}/hangup").raise_for_status()
    r = httpx.post(NUMBER + "/endpoints/ap-A-1/retire")
    sw_check = httpx.get(SWITCH + "/endpoints/retire-check",
                         params={"endpoint": "ap-A-1"}).json()["endpoints"][0]
    check("1.11 全部旧代次呼叫失败/挂机后旧接入点可退役",
          r.status_code == 200 and sw_check["retirable"] is True,
          f"active_calls={sw_check['active_calls']}")


# ---------------------------------------------------------------- 场景二

def scenario_2_cancel_intent_after_success() -> None:
    section("场景 2：结果未知时登记取消意向；核清为已切 -> 保留成功携转，不倒写归属")
    nums = ["13900000004", "13900000005"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums, "carrier": "CarrierB", "endpoint": "ap-B-10"
    }).raise_for_status()
    pr = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-10"
    }).json()
    port_id, switch_id = pr["port_id"], pr["switch_id"]

    cancel = httpx.post(f"{NUMBER}/port-requests/{port_id}/cancel",
                        json={"reason": "customer changed mind"}).json()
    check("2.1 结果未知时取消只登记意向，状态仍 SWITCHING",
          cancel["cancel_intent"] is True and cancel["status"] == "SWITCHING")

    httpx.post(f"{SWITCH}/switches/{switch_id}/execute",
               json={"outcome": "succeed"}).raise_for_status()
    rec = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
    owners = {httpx.get(f"{NUMBER}/numbers/{n}").json()["owner"] for n in nums}
    check("2.2 核清为已切换：保留成功携转，取消意向不能倒写归属",
          rec["status"] == "SWITCH_SUCCEEDED" and rec["cancel_intent_ignored"] is True
          and owners == {"CarrierB"}, str(owners))
    check("2.3 切换事实可按切换ID永久查询",
          httpx.get(f"{SWITCH}/switches/{switch_id}").json()["status"] == "SUCCEEDED")


# ---------------------------------------------------------------- 场景三

def scenario_3_cancel_before_execution_and_switch_failed() -> None:
    section("场景 3：执行前取消直接撤销；交换机全败批次按失败核清")
    # 3a 执行前取消（PREPARED 只在提交交换机前瞬间存在，这里用提交失败路径模拟未交付）
    # 3b 已交付且交换机执行失败：有取消意向 -> 撤销；归属不动
    nums = ["13900000006", "13900000007"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums, "carrier": "CarrierB", "endpoint": "ap-B-11"
    }).raise_for_status()
    pr = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-11"
    }).json()
    port_id, switch_id = pr["port_id"], pr["switch_id"]
    httpx.post(f"{NUMBER}/port-requests/{port_id}/cancel", json={}).raise_for_status()

    out = httpx.post(f"{SWITCH}/switches/{switch_id}/execute",
                     json={"outcome": "fail", "reason": "simulated gateway fault"}).json()
    check("3.1 交换机整批全败：routes 代次不推进",
          out["status"] == "FAILED" and out["generation"] is None)
    rec = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
    owners = {httpx.get(f"{NUMBER}/numbers/{n}").json()["owner"] for n in nums}
    check("3.2 没切且有取消意向 -> 撤销为 CANCELLED，归属保持 CarrierA",
          rec["status"] == "CANCELLED" and owners == {"CarrierA"}, rec["status"])

    # 另一批：无取消意向但交换机失败 -> SWITCH_FAILED，可重新发起
    nums2 = ["13900000008"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums2
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums2, "carrier": "CarrierB", "endpoint": "ap-B-12"
    }).raise_for_status()
    pr2 = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums2, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-12"
    }).json()
    httpx.post(f"{SWITCH}/switches/{pr2['switch_id']}/execute",
               json={"outcome": "fail"}).raise_for_status()
    rec2 = httpx.post(f"{NUMBER}/port-requests/{pr2['port_id']}/reconcile", json={}).json()
    check("3.3 无取消意向的失败批次记 SWITCH_FAILED，号码未动",
          rec2["status"] == "SWITCH_FAILED"
          and httpx.get(f"{NUMBER}/numbers/{nums2[0]}").json()["owner"] == "CarrierA")


# ---------------------------------------------------------------- 场景四

def scenario_4_unknown_timeout_then_reconcile() -> None:
    section("场景 4：切换结果未知（超时）不等于失败；核清前一切照旧，核清后才定性")
    nums = ["13900000009", "13900000010"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums, "carrier": "CarrierC", "endpoint": "ap-C-20"
    }).raise_for_status()
    pr = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums, "carrier_from": "CarrierA", "carrier_to": "CarrierC",
        "endpoint": "ap-C-20"
    }).json()
    port_id, switch_id = pr["port_id"], pr["switch_id"]

    # 不执行 execute，模拟结果未知；核清应返回 unresolved 而非失败
    rec = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
    owners = {httpx.get(f"{NUMBER}/numbers/{n}").json()["owner"] for n in nums}
    check("4.1 EXECUTING 核清为未决，归属不动、旧接入点继续服务",
          rec.get("resolved") is False and owners == {"CarrierA"})
    c = httpx.post(NUMBER + "/calls/select", json={"number": nums[0]}).json()
    check("4.2 未决期间新呼叫仍由交换机权威选择到旧接入点",
          c["endpoint"] == "ap-A-1" and c["switch_pending"] == switch_id)

    # 交换机此刻才完成切换，再次核清即成功
    httpx.post(f"{SWITCH}/switches/{switch_id}/execute",
               json={"outcome": "succeed"}).raise_for_status()
    rec2 = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
    check("4.3 延迟出结果后再次核清成功，归属转 CarrierC",
          rec2["status"] == "SWITCH_SUCCEEDED"
          and httpx.get(f"{NUMBER}/numbers/{nums[0]}").json()["owner"] == "CarrierC")


# ---------------------------------------------------------------- 场景五

def scenario_5_concurrent_port_and_calls() -> None:
    section("场景 5：受控并发 —— 一批携转与大量呼叫选择交错，每条呼叫代次明确")
    nums = ["13900000011", "13900000012"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums, "carrier": "CarrierB", "endpoint": "ap-B-30"
    }).raise_for_status()
    pr = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-30"
    }).json()
    switch_id = pr["switch_id"]

    selected: list[dict] = []

    def make_call(i: int) -> dict:
        r = httpx.post(NUMBER + "/calls/select",
                       json={"number": nums[i % 2]}).json()
        selected.append(r)
        return r

    # 第一批 6 个并发选择：必然落在切换前的旧代次
    with ThreadPoolExecutor(max_workers=6) as pool:
        before = [f.result() for f in
                  [pool.submit(make_call, i) for i in range(6)]]

    # 在呼叫风暴中间执行整批切换
    switched = httpx.post(f"{SWITCH}/switches/{switch_id}/execute",
                          json={"outcome": "succeed"}).json()
    new_generation = switched["generation"]

    # 第二批 6 个并发选择：必然落在切换后的新代次
    with ThreadPoolExecutor(max_workers=6) as pool:
        after = [f.result() for f in
                 [pool.submit(make_call, i) for i in range(6, 12)]]

    gens = {c["generation"] for c in selected}
    endpoints = {c["endpoint"] for c in selected}
    check("5.1 切换前后的呼叫分别落在两个代次、两个接入点",
          gens == {before[0]["generation"], new_generation}
          and endpoints == {"ap-A-1", "ap-B-30"},
          f"gens={gens}, endpoints={endpoints}, new_generation={new_generation}")
    # 同代次呼叫的接入点必须一致，绝不允许旧代次指向新接入点或反之
    gen_to_endpoint: dict[int, str] = {}
    consistent = True
    for c in selected:
        seen = gen_to_endpoint.setdefault(c["generation"], c["endpoint"])
        if seen != c["endpoint"]:
            consistent = False
    old_gen = before[0]["generation"]
    consistent = (
        consistent
        and gen_to_endpoint[old_gen] == "ap-A-1"
        and gen_to_endpoint[new_generation] == "ap-B-30"
        and all(c["generation"] == old_gen for c in before)
        and all(c["generation"] == new_generation for c in after)
    )
    check("5.2 没有任何呼叫出现跨代次错路由（同代次必同接入点，确认不重查归属）",
          consistent,
          f"gen_to_endpoint={gen_to_endpoint}, before=6, after=6")

    httpx.post(f"{NUMBER}/port-requests/{pr['port_id']}/reconcile", json={}).raise_for_status()
    # 所有呼叫都能按其固化代次延迟确认，且确认结果不重查归属
    for c in selected[:6]:
        conf = httpx.post(f"{NUMBER}/calls/{c['call_id']}/confirm",
                          json={"accept": True}).json()
        if not (conf["endpoint"] == c["endpoint"] and conf["generation"] == c["generation"]):
            check("5.3 延迟确认严格沿用选择时代次/接入点", False, c["call_id"])
            break
    else:
        check("5.3 延迟确认严格沿用选择时代次/接入点", True)


# ---------------------------------------------------------------- 场景六

def scenario_6_second_port_and_stale_reply() -> None:
    section("场景 6：成功后再次携转；旧申请的延迟回复不得改写后一次归属")
    num = "13900000013"
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": num, "owner": "CarrierA", "endpoint": "ap-A-1"}
    ]}).raise_for_status()

    def port_once(carrier_to: str, endpoint: str) -> tuple[str, int]:
        owner_before = httpx.get(f"{NUMBER}/numbers/{num}").json()["owner"]
        httpx.post(NUMBER + "/endpoints/prepare", json={
            "numbers": [num], "carrier": carrier_to, "endpoint": endpoint
        }).raise_for_status()
        r = httpx.post(NUMBER + "/port-requests", json={
            "numbers": [num], "carrier_from": owner_before,
            "carrier_to": carrier_to, "endpoint": endpoint
        }).json()
        sw = r["switch_id"]
        executed = httpx.post(f"{SWITCH}/switches/{sw}/execute",
                              json={"outcome": "succeed"}).json()
        httpx.post(f"{NUMBER}/port-requests/{r['port_id']}/reconcile",
                   json={}).raise_for_status()
        return r["port_id"], executed["generation"]

    p1, gen1 = port_once("CarrierB", "ap-B-40")
    sw1 = httpx.get(f"{NUMBER}/port-requests/{p1}").json()["switch_id"]
    check("6.1 第一次携转 A->B 成功",
          httpx.get(f"{NUMBER}/numbers/{num}").json()["owner"] == "CarrierB"
          and httpx.get(f"{NUMBER}/numbers/{num}").json()["generation"] == gen1)

    p2, gen2 = port_once("CarrierC", "ap-C-41")
    sw2 = httpx.get(f"{NUMBER}/port-requests/{p2}").json()["switch_id"]
    owner_now = httpx.get(f"{NUMBER}/numbers/{num}").json()
    check("6.2 从当前归属 B 发起第二次携转 B->C 成功，代次严格推进",
          owner_now["owner"] == "CarrierC"
          and owner_now["generation"] == gen2 and gen2 > gen1,
          f"{gen1} -> {gen2}")

    # 旧申请 p1 的延迟回复（旧代次）到达：必须被代次防护忽略
    late = httpx.post(NUMBER + "/internal/switch-callback", json={
        "switch_id": sw1, "port_id": p1, "status": "SUCCEEDED", "generation": gen1
    }).json()
    owner_after = httpx.get(f"{NUMBER}/numbers/{num}").json()
    check("6.3 旧申请延迟回复被忽略，归属仍是 CarrierC/最新代次",
          late["applied"] is False and owner_after["owner"] == "CarrierC"
          and owner_after["generation"] == gen2, str(late))


# ---------------------------------------------------------------- 场景七

def scenario_7_restart_reconciliation() -> tuple[str, str]:
    section("场景 7：两个服务分别重启后，未决申请仍可核清（状态全在各自 SQLite）")
    nums = ["13900000014", "13900000015"]
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": n, "owner": "CarrierA", "endpoint": "ap-A-1"} for n in nums
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": nums, "carrier": "CarrierB", "endpoint": "ap-B-50"
    }).raise_for_status()
    pr = httpx.post(NUMBER + "/port-requests", json={
        "numbers": nums, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
        "endpoint": "ap-B-50"
    }).json()
    check("7.1 重启前申请处于 SWITCHING，归属未变",
          pr["status"] == "SWITCHING"
          and httpx.get(f"{NUMBER}/numbers/{nums[0]}").json()["owner"] == "CarrierA")
    return pr["port_id"], pr["switch_id"]


def scenario_7_after_restart(port_id: str, switch_id: str) -> None:
    # 重启后先确认两边数据都还在
    pr = httpx.get(f"{NUMBER}/port-requests/{port_id}").json()
    sw = httpx.get(f"{SWITCH}/switches/{switch_id}").json()
    check("7.2 重启后两库状态均保留：管理侧 SWITCHING / 交换机 EXECUTING",
          pr["status"] == "SWITCHING" and sw["status"] == "EXECUTING")

    # 交换机重启后依然能执行并回调（用真实 HTTP notify_url）
    out = httpx.post(f"{SWITCH}/switches/{switch_id}/execute", json={
        "outcome": "succeed",
        "notify_url": f"{NUMBER}/internal/switch-callback",
    }).json()
    check("7.3 重启后交换机执行成功并真实回调管理服务",
          out["status"] == "SUCCEEDED" and out.get("callback_error") is None,
          str(out.get("callback_error")))
    pr_after = httpx.get(f"{NUMBER}/port-requests/{port_id}").json()
    check("7.4 回调经统一核清路径落盘，归属已更新（无需人工再操作）",
          pr_after["status"] == "SWITCH_SUCCEEDED"
          and httpx.get(f"{NUMBER}/numbers/{pr_after['numbers'][0]}").json()["owner"]
          == "CarrierB")
    # 再人工核清一次，验证幂等
    again = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
    check("7.5 核清接口幂等", again.get("idempotent") is True and again["status"] == "SWITCH_SUCCEEDED")


# ---------------------------------------------------------------- 场景八

def scenario_8_queries_and_validation() -> None:
    section("场景 8：查询能力与输入校验（混归属拒绝、单归属约束）")
    httpx.post(NUMBER + "/admin/seed", json={"numbers": [
        {"number": "13900000020", "owner": "CarrierA", "endpoint": "ap-A-1"},
        {"number": "13900000021", "owner": "CarrierB", "endpoint": "ap-B-9"},
    ]}).raise_for_status()
    httpx.post(NUMBER + "/endpoints/prepare", json={
        "numbers": ["13900000020", "13900000021"],
        "carrier": "CarrierC", "endpoint": "ap-C-60",
    }).raise_for_status()
    r = httpx.post(NUMBER + "/port-requests", json={
        "numbers": ["13900000020", "13900000021"],
        "carrier_from": "CarrierA", "carrier_to": "CarrierC", "endpoint": "ap-C-60",
    })
    check("8.1 一批号码现归属不一致时拒绝携转(409)", r.status_code == 409)

    r2 = httpx.post(NUMBER + "/port-requests", json={
        "numbers": ["139000009999"], "carrier_from": "CarrierA",
        "carrier_to": "CarrierC", "endpoint": "ap-C-60",
    })
    check("8.2 不存在号码拒绝(404)", r2.status_code == 404)

    diag = httpx.get(NUMBER + "/diagnostics/generations").json()
    check("8.3 可查询各代次路由与接入点退役状态",
          "switch_route_generations" in diag and "endpoints" in diag
          and "local_call_generations" in diag,
          json.dumps(diag["switch_route_generations"], ensure_ascii=False))

    ledger = httpx.get(NUMBER + "/ownership/ledger").json()["ledger"]
    check("8.4 归属变更流水完整可追溯（每次变化带代次与申请ID）",
          len(ledger) >= 5 and all("generation" in x for x in ledger),
          f"ledger entries={len(ledger)}")


def main() -> int:
    import os
    wait_healthy()
    if os.environ.get("DEMO_AFTER_RESTART") == "1":
        # 第二阶段：两个服务均已重启，仅恢复重启前留下的未决申请并核清
        port_id, switch_id = json.loads(os.environ["RESTART_CONTEXT"])
        section("场景 7（续）：服务重启后核清未决申请")
        scenario_7_after_restart(port_id, switch_id)
        print(f"\n重启后检查项：{len(results)} 条，失败 {check.failed} 条")
        return 1 if check.failed else 0

    scenario_1_full_success_with_calls()
    scenario_2_cancel_intent_after_success()
    scenario_3_cancel_before_execution_and_switch_failed()
    scenario_4_unknown_timeout_then_reconcile()
    scenario_5_concurrent_port_and_calls()
    scenario_6_second_port_and_stale_reply()
    scenario_8_queries_and_validation()

    # 制造一个 SWITCHING 未决申请，留给两个服务重启后核清
    port_id, switch_id = scenario_7_restart_reconciliation()
    print("\n" + "#" * 78)
    print("第一阶段完成。运行 restart_services.sh 重启两个服务并自动进入第二阶段")
    print("#" * 78)
    print(f"RESTART_CONTEXT={json.dumps([port_id, switch_id])}")

    print(f"\n重启前检查项：{len(results)} 条，失败 {check.failed} 条")
    return 1 if check.failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
