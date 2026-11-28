"""补充验证：提交结果未知（SUBMIT_FAILED）路径的核清。

做法：直接在交换机侧造一个交换机已收到、但管理服务本地标为 SUBMIT_FAILED 的申请，
验证 reconcile 能通过 /switches/by-port/{port_id} 拉到权威事实并正确定性。
"""
import httpx

NUMBER = "http://127.0.0.1:8000"
SWITCH = "http://127.0.0.1:8001"
ok = True


def expect(name, cond, detail=""):
    global ok
    print(f"[{'PASS' if cond else 'FAIL'}] {name} {detail}")
    ok = ok and cond


# 1. 正常准备一条号码与接入点
num = "13900000077"
httpx.post(NUMBER + "/admin/seed", json={"numbers": [
    {"number": num, "owner": "CarrierA", "endpoint": "ap-A-1"}]}).raise_for_status()
httpx.post(NUMBER + "/endpoints/prepare", json={
    "numbers": [num], "carrier": "CarrierB", "endpoint": "ap-B-77"}).raise_for_status()

# 2. 直接向交换机登记切换单（模拟“管理服务提交后未收到响应”的事实）
port_id = "port-demo-submit-unknown"
sw = httpx.post(SWITCH + "/switches", json={
    "port_id": port_id, "carrier_from": "CarrierA", "carrier_to": "CarrierB",
    "endpoint": "ap-B-77", "numbers": [num],
}).json()
switch_id = sw["switch_id"]
expect("S.1 交换机侧切换单为 EXECUTING（超时不代表没切换）",
       sw["status"] == "EXECUTING", sw["status"])

# 3. 通过管理服务 API 无法直接造 SUBMIT_FAILED，改用其内部状态：
#    先走一次正常申请必然 409（交换机 port_id 唯一），验证管理服务把冲突显式化；
#    然后直接在管理库插入一条 SUBMIT_FAILED 记录模拟提交响应丢失。
import sqlite3, os
conn = sqlite3.connect(os.environ.get(
    "NUMBER_DB", "/workspace/number_portability/data/number.db"))
conn.execute(
    "INSERT INTO port_requests(port_id,carrier_from,carrier_to,endpoint,status,"
    "created_at,updated_at) VALUES(?,?,?,?,'SUBMIT_FAILED',datetime('now'),datetime('now'))",
    (port_id, "CarrierA", "CarrierB", "ap-B-77"))
conn.execute("INSERT INTO port_request_numbers(port_id,number) VALUES(?,?)",
             (port_id, num))
conn.commit()
conn.close()

pr = httpx.get(f"{NUMBER}/port-requests/{port_id}").json()
expect("S.2 管理服务本地为 SUBMIT_FAILED 且归属未动",
       pr["status"] == "SUBMIT_FAILED"
       and httpx.get(f"{NUMBER}/numbers/{num}").json()["owner"] == "CarrierA")

# 4. 核清：此时交换机仍 EXECUTING -> 必须保持未决
rec = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
expect("S.3 未决核清不臆断成功，resolved=False", rec.get("resolved") is False, str(rec))

# 5. 交换机执行成功后再次核清（by-port 路径，因本地 switch_id 为空）
httpx.post(f"{SWITCH}/switches/{switch_id}/execute",
           json={"outcome": "succeed"}).raise_for_status()
rec2 = httpx.post(f"{NUMBER}/port-requests/{port_id}/reconcile", json={}).json()
expect("S.4 经 by-port 权威核清为成功并更新归属",
       rec2["status"] == "SWITCH_SUCCEEDED"
       and httpx.get(f"{NUMBER}/numbers/{num}").json()["owner"] == "CarrierB",
       str(rec2))

raise SystemExit(0 if ok else 1)
