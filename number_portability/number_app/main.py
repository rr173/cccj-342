"""号码管理服务（独立数据库、独立 HTTP 服务）。

关键纪律：
- 本地数据库更新绝不等于交换机已切换；SWITCHING 期间归属保持旧运营商，
  只有核清到交换机 SUCCEEDED 事实后才改写归属；
- 取消意向不能倒写归属：结果未知时仅登记 cancel_intent，
  核清结果为成功则保留成功携转，为失败（或未切）才撤销；
- 未核清期间：旧方不能对同批号码发起另一份携转，新方接入点不能撤；
- 呼叫选择以交换机返回的权威代次结果为准并落盘，确认时不重查、不改道。
"""
import json
import os
import uuid
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException

from . import db
from .schemas import (
    AssignAllocationReq,
    CallSelectReq,
    CancelReq,
    DeactivateReq,
    EndpointPrepareReq,
    NumberClockAdvanceReq,
    PortRequestReq,
    ReconcileReq,
    ReissueReq,
    SeedReq,
)

SWITCH_BASE = os.environ.get("SWITCH_URL", "http://127.0.0.1:8001")
LEDGER_BASE = os.environ.get("LEDGER_URL", "http://127.0.0.1:8002")

app = FastAPI(title="Number Portability Management (independent DB)", version="1.0")
client = httpx.Client(base_url=SWITCH_BASE, timeout=10)
ledger_client = httpx.Client(base_url=LEDGER_BASE, timeout=10)

UNRESOLVED = ("SWITCHING",)
TERMINAL = ("SWITCH_SUCCEEDED", "SWITCH_FAILED", "CANCELLED")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@app.on_event("startup")
def _startup() -> None:
    db.init_db()


@app.get("/health")
def health() -> dict:
    return {"service": "number-management", "status": "ok"}


def _http_4xx(exc: httpx.HTTPStatusError) -> HTTPException:
    detail = exc.response.text
    try:
        detail = exc.response.json()
    except Exception:
        pass
    if isinstance(detail, dict):
        # 结构化错误原样透传，调用方可据 error 字段判断（如号码停用闸门）；
        # 去掉 FastAPI 多余的一层 detail 包裹，避免 {"detail":{"detail":...}}
        if set(detail.keys()) == {"detail"} and isinstance(detail["detail"], dict):
            detail = detail["detail"]
        return HTTPException(exc.response.status_code, detail)
    return HTTPException(exc.response.status_code, f"switch rejected: {detail}")


def _upstream_error(service: str, exc: httpx.HTTPStatusError) -> HTTPException:
    detail = exc.response.text
    try:
        detail = exc.response.json()
    except Exception:
        pass
    return HTTPException(exc.response.status_code, f"{service} rejected: {detail}")


def _switch_call(method: str, path: str, payload: dict | None = None):
    """交换机是模拟时钟与闸门的唯一权威；结果未知必须显式向上报，不能吞。"""
    try:
        resp = client.request(method, path, json=payload)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable on {path}: {exc}") from exc
    try:
        body = resp.json()
    except ValueError:
        body = {"raw": resp.text}
    return resp.status_code, body


def _ledger_call(method: str, path: str, payload: dict | None = None):
    try:
        resp = ledger_client.request(method, path, json=payload)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"ledger unreachable on {path}: {exc}") from exc
    try:
        body = resp.json()
    except ValueError:
        body = {"raw": resp.text}
    return resp.status_code, body


def _clock_now() -> int:
    status, body = _switch_call("GET", "/contact-center/clock")
    if status != 200:
        raise HTTPException(502, f"switch clock unavailable: {body}")
    return int(body["clock_now"])


# ---------- 种子归属灌入 ----------

@app.post("/admin/seed")
def seed(req: SeedReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        inserted, skipped = 0, 0
        for item in req.numbers:
            if conn.execute(
                "SELECT 1 FROM numbers WHERE number=?", (item.number,)
            ).fetchone():
                skipped += 1
                continue
            conn.execute(
                "INSERT INTO numbers(number,owner,endpoint,generation,updated_at)"
                " VALUES(?,?,?,0,?)",
                (item.number, item.owner, item.endpoint, _now()),
            )
            conn.execute(
                "INSERT INTO endpoints(endpoint,carrier,number,status,created_at)"
                " VALUES(?,?,?,'READY',?)",
                (item.endpoint, item.owner, item.number, _now()),
            )
            conn.execute(
                "INSERT INTO ownership_ledger(number,old_owner,new_owner,generation,"
                "port_id,at) VALUES(?,?,?,0,NULL,?)",
                (item.number, None, item.owner, _now()),
            )
            inserted += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    # 同步给交换机初始路由（失败则整体报错，种子未同步不允许演练）
    try:
        client.post(
            "/internal/routes",
            json={
                "routes": [
                    {"number": i.number, "carrier": i.owner, "endpoint": i.endpoint}
                    for i in req.numbers
                ]
            },
        ).raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable while seeding: {exc}")
    return {"inserted": inserted, "skipped_existing": skipped}


# ---------- 接入点：新运营商先准备 ----------

@app.post("/endpoints/prepare")
def prepare_endpoint(req: EndpointPrepareReq) -> dict:
    numbers = list(dict.fromkeys(req.numbers))
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        prepared, existed = [], []
        for number in numbers:
            row = conn.execute(
                "SELECT owner FROM numbers WHERE number=?", (number,)
            ).fetchone()
            if row is None:
                conn.rollback()
                raise HTTPException(404, f"number {number} not found")
            # 未核清期间，新方接入点不能撤；这里同时禁止对未决批次号码重复准备别的接入点
            # 注意：SWITCH_SUCCEEDED/SWITCH_FAILED/CANCELLED 均已终态，不再阻塞后续动作
            inflight = conn.execute(
                "SELECT pr.port_id FROM port_requests pr"
                " JOIN port_request_numbers pn ON pn.port_id=pr.port_id"
                " WHERE pn.number=? AND pr.status IN ('SWITCHING','SUBMIT_FAILED')",
                (number,),
            ).fetchone()
            if inflight is not None:
                conn.rollback()
                raise HTTPException(
                    409,
                    f"number {number} has unresolved port request {inflight['port_id']}",
                )
            dup = conn.execute(
                "SELECT status FROM endpoints WHERE endpoint=? AND number=?",
                (req.endpoint, number),
            ).fetchone()
            if dup is not None:
                if dup["status"] == "RETIRED":
                    conn.rollback()
                    raise HTTPException(409, f"endpoint {req.endpoint}/{number} already retired")
                existed.append(number)
                continue
            conn.execute(
                "INSERT INTO endpoints(endpoint,carrier,number,status,created_at)"
                " VALUES(?,?,?,'READY',?)",
                (req.endpoint, req.carrier, number, _now()),
            )
            prepared.append(number)
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {"endpoint": req.endpoint, "carrier": req.carrier, "prepared": prepared, "existed": existed}


# ---------- 携转申请 + 提交交换机（申请与提交一体） ----------

@app.post("/port-requests")
def create_port_request(req: PortRequestReq) -> dict:
    numbers = list(dict.fromkeys(req.numbers))
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        # 校验 1：号码都存在，且现归属全部相同（=carrier_from）
        owners = set()
        for number in numbers:
            row = conn.execute(
                "SELECT owner FROM numbers WHERE number=?", (number,)
            ).fetchone()
            if row is None:
                conn.rollback()
                raise HTTPException(404, f"number {number} not found")
            owners.add(row["owner"])
        if owners != {req.carrier_from}:
            conn.rollback()
            raise HTTPException(
                409,
                f"all numbers must currently belong to carrier_from={req.carrier_from}, got {sorted(owners)}",
            )
        if req.carrier_from == req.carrier_to:
            conn.rollback()
            raise HTTPException(409, "carrier_from and carrier_to must differ")

        # 校验 2：未核清期间，旧方不能对其中任一号码发起另一份携转；
        #        停用/隔离/再发放中的号码也不能发起携转
        for number in numbers:
            _port_eligible_check(conn, number)
            inflight = conn.execute(
                "SELECT pr.port_id FROM port_requests pr"
                " JOIN port_request_numbers pn ON pn.port_id=pr.port_id"
                " WHERE pn.number=? AND pr.status='SWITCHING'",
                (number,),
            ).fetchone()
            if inflight is not None:
                conn.rollback()
                raise HTTPException(
                    409,
                    f"number {number} is in unresolved port request {inflight['port_id']};"
                    " reconcile it before another port request",
                )

        # 校验 3：新运营商已为整批号码准备好该接入点
        for number in numbers:
            ep = conn.execute(
                "SELECT status FROM endpoints WHERE endpoint=? AND number=? AND carrier=?",
                (req.endpoint, number, req.carrier_to),
            ).fetchone()
            if ep is None:
                conn.rollback()
                raise HTTPException(
                    409,
                    f"carrier {req.carrier_to} must prepare endpoint {req.endpoint}"
                    f" for number {number} before applying",
                )
            if ep["status"] != "READY":
                conn.rollback()
                raise HTTPException(409, f"endpoint {req.endpoint}/{number} not READY")

        port_id = "port-" + uuid.uuid4().hex
        conn.execute(
            "INSERT INTO port_requests(port_id,carrier_from,carrier_to,endpoint,status,"
            "created_at,updated_at) VALUES(?,?,?,?, 'PREPARED',?,?)",
            (port_id, req.carrier_from, req.carrier_to, req.endpoint, _now(), _now()),
        )
        conn.executemany(
            "INSERT INTO port_request_numbers(port_id,number) VALUES(?,?)",
            [(port_id, n) for n in numbers],
        )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise

    # 提交交换机；网络异常不等于交换机没收到 —— 标记 SUBMIT_FAILED 等待核清
    try:
        resp = client.post(
            "/switches",
            json={
                "port_id": port_id,
                "carrier_from": req.carrier_from,
                "carrier_to": req.carrier_to,
                "endpoint": req.endpoint,
                "numbers": numbers,
            },
        )
        resp.raise_for_status()
        switch_id = resp.json()["switch_id"]
    except httpx.HTTPStatusError as exc:
        _mark_submit_failed(port_id, str(exc.response.text))
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        _mark_submit_failed(port_id, str(exc))
        raise HTTPException(
            502,
            f"switch submission unknown (port {port_id} kept for reconciliation): {exc}",
        )

    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE port_requests SET status='SWITCHING', switch_id=?, updated_at=?"
            " WHERE port_id=? AND status='PREPARED'",
            (switch_id, _now(), port_id),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "port_id": port_id,
        "switch_id": switch_id,
        "status": "SWITCHING",
        "numbers": numbers,
        "note": "submitted; outcome unknown until reconciled. Timeout is not failure.",
    }


def _mark_submit_failed(port_id: str, reason: str) -> None:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE port_requests SET status='SUBMIT_FAILED', updated_at=? WHERE port_id=?",
            (_now(), port_id),
        )
        conn.execute(
            "INSERT INTO switch_callbacks(switch_id,port_id,status,generation,applied,"
            "note,at) VALUES('',?,'SUBMIT_FAILED',NULL,0,?,?)",
            (port_id, reason, _now()),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


# ---------- 取消：执行前可取消；结果未知只登记意向 ----------

@app.post("/port-requests/{port_id}/cancel")
def cancel_port_request(port_id: str, req: CancelReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        pr = conn.execute(
            "SELECT * FROM port_requests WHERE port_id=?", (port_id,)
        ).fetchone()
        if pr is None:
            conn.rollback()
            raise HTTPException(404, "port request not found")
        if pr["status"] in ("SWITCH_SUCCEEDED", "SWITCH_FAILED", "CANCELLED"):
            conn.rollback()
            raise HTTPException(409, f"port request already terminal: {pr['status']}")
        if pr["status"] == "PREPARED":
            # 尚未交给交换机：直接撤销
            conn.execute(
                "UPDATE port_requests SET status='CANCELLED', cancel_reason=?,"
                " updated_at=?, decided_at=? WHERE port_id=?",
                (req.reason, _now(), _now(), port_id),
            )
            conn.commit()
            return {"port_id": port_id, "status": "CANCELLED", "cancel_intent": False}
        # SWITCHING / SUBMIT_FAILED：只能登记取消意向，归属一个字都不改
        conn.execute(
            "UPDATE port_requests SET cancel_intent=1, cancel_reason=?, updated_at=?"
            " WHERE port_id=?",
            (req.reason, _now(), port_id),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "port_id": port_id,
        "status": "SWITCHING",
        "cancel_intent": True,
        "note": "outcome unknown; intent recorded. Reconcile to decide: not switched -> revoke, switched -> keep successful port. Intent never rewrites ownership.",
    }


# ---------- 核清：以交换机事实为准，幂等，重启后仍可执行 ----------

@app.post("/port-requests/{port_id}/reconcile")
def reconcile(port_id: str, req: ReconcileReq) -> dict:
    conn = db.get_conn()
    pr = conn.execute(
        "SELECT * FROM port_requests WHERE port_id=?", (port_id,)
    ).fetchone()
    if pr is None:
        raise HTTPException(404, "port request not found")
    if pr["status"] in TERMINAL:
        return {"port_id": port_id, "status": pr["status"], "idempotent": True}

    # 向交换机取权威事实
    if pr["switch_id"]:
        url = f"/switches/{pr['switch_id']}"
    else:
        url = f"/switches/by-port/{port_id}"
    try:
        resp = client.get(url)
        if resp.status_code == 404:
            # 交换机侧没有单：提交确实未生效
            return _reconcile_not_switched(port_id, "switch has no order for this request")
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable; still unresolved: {exc}")

    fact = resp.json()
    if fact["status"] == "EXECUTING":
        # 结果未知：维持现状，绝不能返回未经证实的新路由
        return {
            "port_id": port_id,
            "status": "SWITCHING",
            "switch_status": "EXECUTING",
            "resolved": False,
            "note": "still unknown on switch; ownership unchanged, keep old endpoint in service",
        }
    if fact["status"] == "FAILED":
        return _reconcile_not_switched(port_id, fact.get("reason") or "switch reported FAILED")
    if fact["status"] == "SUCCEEDED":
        return _reconcile_switched(port_id, fact)
    raise HTTPException(500, f"unexpected switch status {fact['status']}")


def _reconcile_not_switched(port_id: str, reason: str) -> dict:
    """没切（含交换机 FAILED / 无单）：有取消意向则撤销，无取消意向则记失败可重试。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        pr = conn.execute(
            "SELECT * FROM port_requests WHERE port_id=?", (port_id,)
        ).fetchone()
        if pr["status"] in TERMINAL:
            conn.rollback()
            return {"port_id": port_id, "status": pr["status"], "idempotent": True}
        if pr["cancel_intent"]:
            new_status = "CANCELLED"
        else:
            new_status = "SWITCH_FAILED"
        conn.execute(
            "UPDATE port_requests SET status=?, updated_at=?, decided_at=? WHERE port_id=?",
            (new_status, _now(), _now(), port_id),
        )
        conn.execute(
            "INSERT INTO switch_callbacks(switch_id,port_id,status,generation,applied,"
            "note,at) VALUES(?,?,?,NULL,1,?,?)",
            (pr["switch_id"] or "", port_id, new_status, reason, _now()),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "port_id": port_id,
        "status": new_status,
        "resolved": True,
        "ownership_changed": False,
        "note": "verified not switched; ownership unchanged. New operator may now retire the prepared endpoint.",
    }


def _reconcile_switched(port_id: str, fact: dict) -> dict:
    """交换机已成功切换：保留成功携转，取消意向不能倒写归属。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        pr = conn.execute(
            "SELECT * FROM port_requests WHERE port_id=?", (port_id,)
        ).fetchone()
        if pr["status"] in TERMINAL:
            conn.rollback()
            return {"port_id": port_id, "status": pr["status"], "idempotent": True}

        numbers = [
            r["number"]
            for r in conn.execute(
                "SELECT number FROM port_request_numbers WHERE port_id=?", (port_id,)
            ).fetchall()
        ]
        gen_new = fact["generation"]
        for number in numbers:
            row = conn.execute(
                "SELECT owner, generation FROM numbers WHERE number=?", (number,)
            ).fetchone()
            # 代次防护：若本地已因后续携转走到更高代次，本次延迟事实不得覆盖
            if row["generation"] >= gen_new:
                conn.execute(
                    "INSERT INTO switch_callbacks(switch_id,port_id,status,generation,"
                    "applied,note,at) VALUES(?,?, 'SUCCEEDED', ?,0,?,?)",
                    (
                        fact["switch_id"],
                        port_id,
                        gen_new,
                        f"stale: local generation {row['generation']} >= {gen_new}",
                        _now(),
                    ),
                )
                continue
            conn.execute(
                "UPDATE numbers SET owner=?, endpoint=?, generation=?, updated_at=?"
                " WHERE number=?",
                (pr["carrier_to"], pr["endpoint"], gen_new, _now(), number),
            )
            conn.execute(
                "INSERT INTO ownership_ledger(number,old_owner,new_owner,generation,"
                "port_id,at) VALUES(?,?,?,?,?,?)",
                (number, row["owner"], pr["carrier_to"], gen_new, port_id, _now()),
            )
        conn.execute(
            "UPDATE port_requests SET status='SWITCH_SUCCEEDED', generation=?,"
            " updated_at=?, decided_at=? WHERE port_id=?",
            (gen_new, _now(), _now(), port_id),
        )
        conn.execute(
            "INSERT INTO switch_callbacks(switch_id,port_id,status,generation,applied,"
            "note,at) VALUES(?,?, 'SUCCEEDED', ?,1,?,?)",
            (
                fact["switch_id"],
                port_id,
                gen_new,
                "cancel intent ignored: switch already succeeded" if pr["cancel_intent"] else "applied",
                _now(),
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "port_id": port_id,
        "status": "SWITCH_SUCCEEDED",
        "generation": gen_new,
        "resolved": True,
        "ownership_changed": True,
        "cancel_intent_ignored": bool(pr["cancel_intent"]),
    }


# ---------- 交换机回调（延迟回复的真实 HTTP 通道；只登记+核清，不盲信） ----------

@app.post("/internal/switch-callback")
def switch_callback(payload: dict) -> dict:
    switch_id = payload["switch_id"]
    port_id = payload["port_id"]
    conn = db.get_conn()
    pr = conn.execute(
        "SELECT * FROM port_requests WHERE port_id=?", (port_id,)
    ).fetchone()
    if pr is None:
        raise HTTPException(404, "unknown port_id in callback")
    if pr["status"] in TERMINAL:
        conn.execute(
            "INSERT INTO switch_callbacks(switch_id,port_id,status,generation,applied,"
            "note,at) VALUES(?,?,?,?,0,'late callback after terminal state',?)",
            (switch_id, port_id, payload["status"], payload.get("generation"), _now()),
        )
        conn.commit()
        return {"received": True, "applied": False, "note": "terminal; late reply recorded, ownership untouched"}
    # 统一走核清逻辑，保证回调与人工核清走同一条事实路径
    if payload["status"] == "SUCCEEDED":
        result = _reconcile_switched(
            port_id,
            {
                "switch_id": switch_id,
                "status": "SUCCEEDED",
                "generation": payload.get("generation"),
            },
        )
    else:
        result = _reconcile_not_switched(
            port_id, payload.get("reason") or f"callback status {payload['status']}"
        )
    return {"received": True, "applied": True, "result": result}


# ---------- 呼叫：选择走交换机权威结果，确认/挂机透传且本地落盘 ----------

@app.post("/calls/select")
def select_call(req: CallSelectReq) -> dict:
    try:
        resp = client.post("/calls/select", json={"number": req.number})
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable for selection: {exc}")
    sel = resp.json()

    # 关联到涉及该号码的未决携转（仅作展示，路由仍以交换机代次为准）
    conn = db.get_conn()
    port_id = conn.execute(
        "SELECT pn.port_id FROM port_request_numbers pn"
        " JOIN port_requests pr ON pr.port_id=pn.port_id"
        " WHERE pn.number=? AND pr.status='SWITCHING' LIMIT 1",
        (req.number,),
    ).fetchone()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT INTO calls(call_id,number,carrier,endpoint,generation,status,"
            "switch_pending,port_id,selected_at) VALUES(?,?,?,?,'PENDING',?,?,?,?)",
            (
                sel["call_id"],
                req.number,
                sel["carrier"],
                sel["endpoint"],
                sel["generation"],
                sel.get("switch_pending"),
                port_id["port_id"] if port_id else None,
                _now(),
            ),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return sel


@app.post("/calls/{call_id}/confirm")
def confirm_call(call_id: str, payload: dict) -> dict:
    accept = bool(payload.get("accept", True))
    reason = payload.get("reason")
    forward = {"accept": accept, "reason": reason}
    # 透传演练用的故障注入开关（丢失接入确认回复等），只发给交换机，不影响本地判断
    for key in ("drop_billing_reply", "simulate_lost_authorize_reply",
                "simulate_ledger_clock_unavailable"):
        if key in payload:
            forward[key] = bool(payload[key])
    try:
        resp = client.post(f"/calls/{call_id}/confirm", json=forward)
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable for confirm: {exc}")
    out = resp.json()
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE calls SET status=?, reason=?, confirmed_at=? WHERE call_id=?",
            (out["call_status"], reason, _now(), call_id),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return out


@app.post("/calls/{call_id}/hangup")
def hangup_call(call_id: str) -> dict:
    try:
        resp = client.post(f"/calls/{call_id}/hangup")
        resp.raise_for_status()
    except httpx.HTTPStatusError as exc:
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable for hangup: {exc}")
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE calls SET status='HUNG_UP', ended_at=? WHERE call_id=?",
            (_now(), call_id),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return resp.json()


# ---------- 查询：归属 / 携转进度 / 代次呼叫 / 接入点退役 ----------

@app.get("/numbers/{number}")
def get_number(number: str) -> dict:
    row = db.get_conn().execute(
        "SELECT * FROM numbers WHERE number=?", (number,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "number not found")
    return dict(row)


@app.get("/numbers")
def list_numbers() -> dict:
    rows = db.get_conn().execute(
        "SELECT number, owner, endpoint, generation FROM numbers ORDER BY number"
    ).fetchall()
    return {"numbers": [dict(r) for r in rows]}


@app.get("/port-requests/{port_id}")
def get_port_request(port_id: str) -> dict:
    conn = db.get_conn()
    pr = conn.execute(
        "SELECT * FROM port_requests WHERE port_id=?", (port_id,)
    ).fetchone()
    if pr is None:
        raise HTTPException(404, "port request not found")
    result = dict(pr)
    result["numbers"] = [
        r["number"]
        for r in conn.execute(
            "SELECT number FROM port_request_numbers WHERE port_id=?", (port_id,)
        ).fetchall()
    ]
    return result


@app.get("/port-requests")
def list_port_requests() -> dict:
    rows = db.get_conn().execute(
        "SELECT port_id, carrier_from, carrier_to, endpoint, status, cancel_intent,"
        " switch_id, generation FROM port_requests ORDER BY created_at"
    ).fetchall()
    return {"port_requests": [dict(r) for r in rows]}


@app.get("/diagnostics/generations")
def generations_view() -> dict:
    """各代次仍在使用的呼叫 + 接入点可退役状态（综合两库事实）。"""
    conn = db.get_conn()
    gens = conn.execute(
        "SELECT generation, carrier, endpoint, COUNT(*) AS local_calls FROM calls"
        " GROUP BY generation, carrier, endpoint ORDER BY generation"
    ).fetchall()
    local = [dict(r) for r in gens]

    # 交换机侧的权威占用事实
    try:
        ep_report = client.get("/endpoints/retire-check").raise_for_status().json()
        switch_gens = client.get("/routes/generations").raise_for_status().json()
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable for diagnostics: {exc}")

    # 本地未决批次引用的接入点一律不可退役
    locked = {
        r["endpoint"]
        for r in conn.execute(
            "SELECT DISTINCT endpoint FROM port_requests WHERE status IN"
            " ('SWITCHING','SUBMIT_FAILED','PREPARED')"
        ).fetchall()
    }
    for item in ep_report["endpoints"]:
        if item["endpoint"] in locked:
            item["retirable"] = False
            item["lock_reason"] = "unresolved port request still references this endpoint"
    return {
        "local_call_generations": local,
        "switch_route_generations": switch_gens["generations"],
        "endpoints": ep_report["endpoints"],
    }


@app.get("/calls")
def list_calls(generation: int | None = None, status: str | None = None) -> dict:
    sql = "SELECT * FROM calls WHERE 1=1"
    params: list = []
    if generation is not None:
        sql += " AND generation=?"
        params.append(generation)
    if status:
        sql += " AND status=?"
        params.append(status)
    sql += " ORDER BY selected_at"
    rows = db.get_conn().execute(sql, params).fetchall()
    return {"calls": [dict(r) for r in rows]}


@app.post("/endpoints/{endpoint}/retire")
def retire_endpoint(endpoint: str) -> dict:
    """接入点退役：未核清引用、交换机仍有占用、仍是当前路由时一律拒绝。"""
    conn = db.get_conn()
    # 校验阶段为只读，不主动开启写事务，避免异常路径遗留事务
    locked = conn.execute(
        "SELECT port_id FROM port_requests WHERE endpoint=? AND status IN"
        " ('SWITCHING','SUBMIT_FAILED','PREPARED') LIMIT 1",
        (endpoint,),
    ).fetchone()
    if locked is not None:
        raise HTTPException(
            409,
            f"endpoint locked by unresolved port request {locked['port_id']}",
        )
    rows = conn.execute(
        "SELECT number, status FROM endpoints WHERE endpoint=?", (endpoint,)
    ).fetchall()
    if not rows:
        raise HTTPException(404, "endpoint not registered")
    if all(r["status"] == "RETIRED" for r in rows):
        return {"endpoint": endpoint, "status": "RETIRED", "idempotent": True}

    # 权威占用核查看交换机
    try:
        report = client.get(
            "/endpoints/retire-check", params={"endpoint": endpoint}
        ).raise_for_status().json()
    except httpx.HTTPStatusError as exc:
        raise _http_4xx(exc)
    except httpx.HTTPError as exc:
        raise HTTPException(502, f"switch unreachable for retire check: {exc}")
    entry = report["endpoints"][0]
    if not entry["retirable"]:
        raise HTTPException(
            409,
            f"endpoint not retirable: active_calls={entry['active_calls']},"
            f" numbers_currently_routed={entry['numbers_currently_routed']}",
        )

    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE endpoints SET status='RETIRED', retired_at=? WHERE endpoint=?",
            (_now(), endpoint),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {"endpoint": endpoint, "status": "RETIRED"}


@app.get("/ownership/ledger")
def ownership_ledger() -> dict:
    rows = db.get_conn().execute(
        "SELECT * FROM ownership_ledger ORDER BY id"
    ).fetchall()
    return {"ledger": [dict(r) for r in rows]}


# ------------------------------------------------ 号码回收 / 隔离 / 再发放
#
# 号池的权威事实 = 三个服务各自的库：
#   号码管理：号码归属/接入点/生命周期（本文件）＋ 操作编号幂等台账；
#   交换机：模拟时钟、停用闸门、路由与分配镜像（两条呼叫入口都经它选择）；
#   账务：每一期分配对应哪个账户、在途电话按哪一期分配扣费。
# 每一步都先落本地意图（operation 台账 + 生命周期），再经真实 HTTP 推进另外两个
# 服务；任一步结果未知都不猜，查询/核清接口按 operation_id 续办。

TERMINAL_STATES = ("REISSUED", "ABANDONED")


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def _canonical(params: dict) -> str:
    return json.dumps(params, sort_keys=True, ensure_ascii=False)


def _op_row(conn, operation_id: str):
    return conn.execute(
        "SELECT * FROM number_operations WHERE operation_id=?", (operation_id,)
    ).fetchone()


def _replay(conn, operation_id: str, op_type: str, params: dict) -> dict:
    """重送同一操作：同参返回原结果（带 replay=true），改参 409。"""
    row = _op_row(conn, operation_id)
    if row is None:
        return {}
    if row["op_type"] != op_type or row["params_json"] != _canonical(params):
        raise HTTPException(
            409,
            {
                "error": "operation_id_conflict",
                "operation_id": operation_id,
                "existing_type": row["op_type"],
                "note": "operation_id reused with different parameters",
            },
        )
    return json.loads(row["result_json"]) | {
        "replay": True,
        "operation_state": row["state"],
    }


def _record_op(conn, operation_id: str, op_type: str, params: dict,
               result: dict, state: str) -> None:
    payload = _canonical(params)
    conn.execute(
        "INSERT INTO number_operations(operation_id,op_type,params_json,result_json,"
        "state,created_at,updated_at) VALUES(?,?,?,?,?,?,?)"
        " ON CONFLICT(operation_id) DO UPDATE SET result_json=excluded.result_json,"
        " state=excluded.state, updated_at=excluded.updated_at",
        (operation_id, op_type, payload, _canonical(result), state,
         _now_iso(), _now_iso()),
    )


def _lifecycle_view(conn, row) -> dict:
    number = row["number"]
    ledger_status, ledger_body = _ledger_call(
        "GET", f"/numbers/{number}/allocations"
    )
    alloc = (
        ledger_body.get("current_allocation")
        if ledger_status == 200 and isinstance(ledger_body, dict)
        else None
    )
    # 当前分配是否已反映本操作的再发放（= 账务侧确已生效）
    new_allocation_effective = bool(
        row["new_allocation_id"]
        and alloc
        and alloc.get("allocation_id") == row["new_allocation_id"]
    )
    return {
        "operation_id": row["operation_id"],
        "number": number,
        "owner": row["owner"],
        "endpoint": row["endpoint"],
        "state": row["state"],
        "allocation_id": row["allocation_id"],
        "effective_clock": row["effective_clock"],
        "quarantine_seconds": row["quarantine_seconds"],
        "reissue_at_clock": row["reissue_at_clock"],
        "reissue_operation_id": row["reissue_operation_id"],
        "new_allocation_id": row["new_allocation_id"],
        "new_account_id": row["new_account_id"],
        "new_generation": row["new_generation"],
        "reason": row["reason"],
        "created_at": row["created_at"],
        "reissued_at": row["reissued_at"],
        "current_allocation": alloc,
        "current_allocation_reflects_reissue": new_allocation_effective,
        "ledger_snapshot_ok": ledger_status == 200,
    }


def _owner_check(conn, number: str) -> tuple[str, str]:
    row = conn.execute(
        "SELECT owner, endpoint FROM numbers WHERE number=?", (number,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, f"number {number} not found")
    return row["owner"], row["endpoint"]


def _port_lock_check(conn, number: str) -> None:
    """号码有未决携转时不能停用。"""
    pending = conn.execute(
        "SELECT pr.port_id, pr.status FROM port_requests pr"
        " JOIN port_request_numbers pn ON pn.port_id=pr.port_id"
        " WHERE pn.number=? AND pr.status IN ('PREPARED','SWITCHING','SUBMIT_FAILED')"
        " LIMIT 1",
        (number,),
    ).fetchone()
    if pending is not None:
        raise HTTPException(
            409,
            {
                "error": "number_has_pending_port",
                "number": number,
                "port_id": pending["port_id"],
                "port_status": pending["status"],
                "note": "reconcile or cancel the port request before deactivating",
            },
        )


def _port_eligible_check(conn, number: str) -> None:
    """停用/隔离/再发放中的号码不能发起携转。"""
    row = conn.execute(
        "SELECT operation_id, state FROM number_lifecycle WHERE number=?"
        " AND state IN ('ACTIVE','QUARANTINED','REISSUE_PENDING') LIMIT 1",
        (number,),
    ).fetchone()
    if row is not None:
        raise HTTPException(
            409,
            {
                "error": "number_in_lifecycle",
                "number": number,
                "operation_id": row["operation_id"],
                "state": row["state"],
                "note": "a stopped/quarantined number cannot start a port request",
            },
        )


@app.post("/numbers/{number}/allocations")
def assign_current_allocation(number: str, req: AssignAllocationReq) -> dict:
    """在号码仍使用时登记它当前这一期分配（旧客户的分配），供停用/回收引用。

    幂等：同一 allocation_id 重送返回已有分配。号码必须在本运营商名下。
    """
    conn = db.get_conn()
    _owner_check(conn, number)
    clock = _clock_now()
    effective = req.effective_at_clock if req.effective_at_clock is not None else clock
    status, body = _ledger_call(
        "POST",
        "/allocations",
        {
            "number": number,
            "allocation_id": req.allocation_id,
            "account_id": req.account_id,
            "effective_at_clock": effective,
            "label": "current allocation declared before deactivation",
        },
    )
    if status >= 400:
        raise HTTPException(status, body)
    ss, sb = _switch_call(
        "POST",
        "/internal/allocations/mirror",
        {
            "number": number,
            "allocation_id": req.allocation_id,
            "effective_at_clock": effective,
        },
    )
    if ss >= 400:
        raise HTTPException(ss, {"stage": "switch_mirror", "detail": sb})
    return {
        "number": number,
        "allocation": body,
        "clock_now": clock,
        "idempotent": bool(body.get("idempotent")),
    }


@app.get("/numbers/{number}/allocation")
def number_allocation_clock(number: str) -> dict:
    """当前分配（以模拟时钟为准）＋ 交换机侧闸门/路由镜像。"""
    _owner_check(db.get_conn(), number)
    ls, lb = _ledger_call("GET", f"/numbers/{number}/allocations")
    ss, sb = _switch_call("GET", f"/internal/allocations/{number}")
    return {
        "number": number,
        "clock_now": _clock_now(),
        "ledger": lb if ls == 200 else {"error": lb, "status": ls},
        "switch": sb if ss == 200 else {"error": sb, "status": ss},
    }


@app.post("/numbers/{number}/deactivate")
def deactivate_number(number: str, req: DeactivateReq) -> dict:
    """停用（回收）一个在用号码：闸门在 effective_at_clock 这一秒生效。

    停用生效后两条呼叫入口都不能为它新建呼叫；已在途的呼叫不受影响，继续按
    它选择时固化的旧分配走原流程。可发放时间 = 生效秒 + 隔离秒数（正整数）。
    """
    params = {
        "number": number,
        "allocation_id": req.allocation_id,
        "effective_at_clock": req.effective_at_clock,
        "quarantine_seconds": req.quarantine_seconds,
        "reason": req.reason,
    }
    conn = db.get_conn()
    replayed = _replay(conn, req.operation_id, "DEACTIVATE", params)
    if replayed:
        return replayed

    owner, endpoint = _owner_check(conn, number)
    _port_lock_check(conn, number)

    # 先落本地意图（同一写事务内复查幂等与并发）：状态 ACTIVE 表示「已受理，等生效」，
    # 同时它就是续办依据；生命周期行是并发下的第二道去重闸门。
    conn.execute("BEGIN IMMEDIATE")
    try:
        replayed = _replay(conn, req.operation_id, "DEACTIVATE", params)
        if replayed:
            conn.rollback()
            return replayed
        clock = _clock_now()
        if req.effective_at_clock < clock:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "effective_clock_in_past",
                    "effective_at_clock": req.effective_at_clock,
                    "clock_now": clock,
                    "note": "deactivation takes effect on a simulated second;"
                            " use the current second for immediate effect",
                },
            )
        existing = conn.execute(
            "SELECT * FROM number_lifecycle WHERE number=? AND state IN"
            " ('ACTIVE','QUARANTINED','REISSUE_PENDING')",
            (number,),
        ).fetchone()
        if existing is not None:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "number_already_in_lifecycle",
                    "number": number,
                    "operation_id": existing["operation_id"],
                    "state": existing["state"],
                },
            )
        reissue_at = req.effective_at_clock + req.quarantine_seconds
        conn.execute(
            "INSERT INTO number_lifecycle(operation_id,number,owner,endpoint,"
            "allocation_id,state,effective_clock,quarantine_seconds,reissue_at_clock,"
            "reason,created_at) VALUES(?,?,?,?,?, 'ACTIVE', ?,?,?,?,?)",
            (req.operation_id, number, owner, endpoint, req.allocation_id,
             req.effective_at_clock, req.quarantine_seconds, reissue_at,
             req.reason, _now_iso()),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise

    # 账务：确保这一期分配已登记（旧分配可能从未绑定账户）
    ls, lb = _ledger_call(
        "POST",
        "/allocations",
        {
            "number": number,
            "allocation_id": req.allocation_id,
            "account_id": None,
            "effective_at_clock": req.effective_at_clock,
            "operation_id": req.operation_id,
            "label": "pre-deactivation allocation",
        },
    )
    if ls >= 400 and ls != 409:
        raise HTTPException(ls, {"stage": "ledger_allocation", "detail": lb})

    # 交换机：落闸（停用生效）。结果未知也不回滚本地意图，留给重送/续办。
    ss, sb = _switch_call(
        "POST",
        "/internal/allocations",
        {
            "number": number,
            "allocation_id": req.allocation_id,
            "hold": True,
            "effective_at_clock": req.effective_at_clock,
            "quarantine_seconds": req.quarantine_seconds,
            "operation_id": req.operation_id,
            "label": req.reason,
        },
    )
    result = {
        "operation_id": req.operation_id,
        "number": number,
        "owner": owner,
        "endpoint": endpoint,
        "allocation_id": req.allocation_id,
        "state": "ACTIVE" if clock < req.effective_at_clock else "QUARANTINED"
        if clock >= reissue_at else "ACTIVE",
        "effective_clock": req.effective_at_clock,
        "clock_now": clock,
        "quarantine_seconds": req.quarantine_seconds,
        "reissue_at_clock": reissue_at,
        "reissue_eligible": clock >= reissue_at,
        "switch": sb if ss < 400 else {"error": sb, "status": ss},
        "switch_ok": ss < 400,
        "note": "number can be reissued by the same carrier at reissue_at_clock",
    }
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        if ss < 400 and clock >= reissue_at:
            conn.execute(
                "UPDATE number_lifecycle SET state='QUARANTINED'"
                " WHERE operation_id=? AND state='ACTIVE'",
                (req.operation_id,),
            )
        _record_op(conn, req.operation_id, "DEACTIVATE", params,
                   {k: v for k, v in result.items() if k != "switch"},
                   "SWITCH_OK" if ss < 400 else "SWITCH_PENDING")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    if ss >= 400:
        raise HTTPException(
            ss, {"operation_id": req.operation_id, "stage": "switch_hold", "detail": sb}
        )
    return result


def _mark_reissue_pending(req, number, lifecycle, params, error) -> None:
    """账务/交换机任一步结果未知：保留 REISSUE_PENDING 与操作台账，供查询与核清续办。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        _record_op(
            conn, req.operation_id, "REISSUE", params,
            {
                "operation_id": req.operation_id,
                "number": number,
                "state": "REISSUE_PENDING",
                "deactivation_operation_id": lifecycle["operation_id"],
                "new_allocation_id": req.allocation_id,
                "new_account_id": req.new_account_id,
                "error": error,
            },
            "REISSUE_PENDING",
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise


@app.post("/numbers/{number}/reissue")
def reissue_number(number: str, req: ReissueReq) -> dict:
    """隔离期满后把号码再发放给同一运营商的另一个已有预付费账户。

    生效即：账务记入新一代分配并绑定新账户、交换机抬起闸门并把路由指向新一代。
    新呼叫用新账户；旧账户的余额、在途占用与历史费用一律留下。
    """
    params = {
        "number": number,
        "allocation_id": req.allocation_id,
        "new_account_id": req.new_account_id,
        "inject_failure": req.inject_failure,
    }
    conn = db.get_conn()
    replayed = _replay(conn, req.operation_id, "REISSUE", params)
    if replayed:
        return replayed

    owner, endpoint = _owner_check(conn, number)
    conn.rollback()  # 收口只读事务；下面开新写事务

    # 新账户必须是「已有预付费账户」，由账务服务判定（存在且已启用）
    ls, lb = _ledger_call("GET", f"/accounts/{req.new_account_id}")
    if ls != 200:
        raise HTTPException(
            ls if ls in (404,) else 502,
            {"error": "new_account_unavailable", "detail": lb},
        )
    if lb.get("status") != "ENABLED":
        raise HTTPException(
            409,
            {
                "error": "new_account_not_enabled",
                "account_id": req.new_account_id,
                "status": lb.get("status"),
            },
        )

    clock = _clock_now()

    # 抢占再发放资格：两个新账户同时申请同一号码时，只有第一个能 CAS 成功。
    # 先落一条 REISSUE_PENDING 生命周期行（唯一索引保证同号码只有一个活动再发放），
    # 失败者在任何账务/交换机副作用发生前就被拒绝。
    conn.execute("BEGIN IMMEDIATE")
    try:
        lifecycle = conn.execute(
            "SELECT * FROM number_lifecycle WHERE number=? AND state IN"
            " ('ACTIVE','QUARANTINED') ORDER BY created_at DESC LIMIT 1",
            (number,),
        ).fetchone()
        if lifecycle is None:
            replayed = _replay(conn, req.operation_id, "REISSUE", params)
            conn.rollback()
            if replayed:
                return replayed
            raise HTTPException(
                409, {"error": "number_not_deactivated", "number": number}
            )
        if clock < lifecycle["reissue_at_clock"]:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "number_still_quarantined",
                    "number": number,
                    "reissue_at_clock": lifecycle["reissue_at_clock"],
                    "clock_now": clock,
                    "remaining_seconds": lifecycle["reissue_at_clock"] - clock,
                },
            )
        cur = conn.execute(
            "UPDATE number_lifecycle SET state='REISSUE_PENDING',"
            " reissue_operation_id=?, new_allocation_id=?, new_account_id=?"
            " WHERE operation_id=? AND state IN ('ACTIVE','QUARANTINED')",
            (req.operation_id, req.allocation_id, req.new_account_id,
             lifecycle["operation_id"]),
        )
        if cur.rowcount != 1:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "number_reissue_in_progress",
                    "number": number,
                    "operation_id": lifecycle["reissue_operation_id"],
                    "state": lifecycle["state"],
                },
            )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise

    if req.inject_failure == "ledger":
        # 演练：账务这一步结果未知。交换机闸门仍落下，新呼叫进不来；
        # 其他号码完全不受影响。操作保持 REISSUE_PENDING，等待 settle 续办。
        _mark_reissue_pending(req, number, lifecycle, params,
                              {"stage": "ledger_allocation", "injected": True,
                               "detail": "simulated unknown ledger outcome"})
        raise HTTPException(
            502,
            {
                "operation_id": req.operation_id,
                "stage": "ledger_allocation",
                "simulated_outcome_unknown": True,
                "note": "reissue not finalized; number stays quarantined;"
                        " new calls to this number are refused; settle to continue",
            },
        )

    # 账务：开启新一代分配（生效秒 = 当前模拟秒），绑定新账户
    ls, lb = _ledger_call(
        "POST",
        "/allocations",
        {
            "number": number,
            "allocation_id": req.allocation_id,
            "account_id": req.new_account_id,
            "effective_at_clock": clock,
            "operation_id": req.operation_id,
            "label": "reissued allocation",
        },
    )
    if ls >= 400:
        _mark_reissue_pending(req, number, lifecycle, params,
                              {"stage": "ledger_allocation", "detail": lb})
        raise HTTPException(ls, {"operation_id": req.operation_id,
                                 "stage": "ledger_allocation", "detail": lb})

    if req.inject_failure == "switch":
        # 演练：账务已配好新分配，但交换机抬闸结果未知。闸门可能已落下也可能没有，
        # 两种情况下新呼叫都不会错配账户：抬闸没生效 -> 409；已生效 -> 新分配已就绪。
        _mark_reissue_pending(req, number, lifecycle, params,
                              {"stage": "switch_release", "injected": True,
                               "detail": "simulated unknown switch outcome"})
        raise HTTPException(
            502,
            {
                "operation_id": req.operation_id,
                "stage": "switch_release",
                "simulated_outcome_unknown": True,
                "note": "ledger allocation is ready; settle to confirm/complete release",
            },
        )

    # 交换机：抬闸（再发放生效），路由进入新一代
    ss, sb = _switch_call(
        "POST",
        "/internal/allocations",
        {
            "number": number,
            "allocation_id": req.allocation_id,
            "hold": False,
            "effective_at_clock": clock,
            "operation_id": req.operation_id,
        },
    )
    if ss >= 400:
        _mark_reissue_pending(req, number, lifecycle, params,
                              {"stage": "switch_release", "detail": sb})
        raise HTTPException(
            ss, {"operation_id": req.operation_id, "stage": "switch_release", "detail": sb}
        )
    new_generation = sb.get("generation")

    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE number_lifecycle SET state='REISSUED', new_allocation_id=?,"
            " new_account_id=?, new_generation=?, reissue_operation_id=?,"
            " reissued_at=? WHERE operation_id=?"
            " AND state IN ('ACTIVE','QUARANTINED','REISSUE_PENDING')",
            (req.allocation_id, req.new_account_id, new_generation,
             req.operation_id, _now_iso(), lifecycle["operation_id"]),
        )
        conn.execute(
            "UPDATE numbers SET generation=generation+1, updated_at=? WHERE number=?",
            (_now_iso(), number),
        )
        generation_now = _number_generation(conn, number)
        conn.execute(
            "INSERT INTO ownership_ledger(number,old_owner,new_owner,generation,"
            "port_id,at) VALUES(?,?,?,?,?,?)",
            (number, owner, owner, generation_now,
             "recycle:" + req.operation_id, _now_iso()),
        )
        result = {
            "operation_id": req.operation_id,
            "number": number,
            "owner": owner,
            "endpoint": endpoint,
            "state": "REISSUED",
            "allocation_id": lifecycle["allocation_id"],
            "new_allocation_id": req.allocation_id,
            "new_account_id": req.new_account_id,
            "new_generation": new_generation,
            "effective_clock": clock,
            "reissue_at_clock": lifecycle["reissue_at_clock"],
            "deactivation_operation_id": lifecycle["operation_id"],
            "switch": sb,
            "note": "new calls use the new account; old balance/in-flight/history"
                    " stay on the old account",
        }
        _record_op(conn, req.operation_id, "REISSUE", params, result,
                   "REISSUED")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return result


def _number_generation(conn, number: str) -> int:
    row = conn.execute(
        "SELECT generation FROM numbers WHERE number=?", (number,)
    ).fetchone()
    return row["generation"] if row else 0


@app.get("/numbers/{number}/lifecycle")
def get_lifecycle(number: str) -> dict:
    conn = db.get_conn()
    _owner_check(conn, number)
    rows = conn.execute(
        "SELECT * FROM number_lifecycle WHERE number=? ORDER BY created_at",
        (number,),
    ).fetchall()
    items = [_lifecycle_view(conn, r) for r in rows]
    clock = _clock_now()
    live = next(
        (i for i in items
         if i["state"] in ("ACTIVE", "QUARANTINED", "REISSUE_PENDING")), None
    )
    return {
        "number": number,
        "clock_now": clock,
        "reissue_eligible": bool(
            live and live["state"] in ("ACTIVE", "QUARANTINED")
            and clock >= live["reissue_at_clock"]
        ),
        "active": live,
        "history": items,
    }


@app.get("/operations/{operation_id}")
def get_operation(operation_id: str) -> dict:
    """按操作编号查询结果；重送过的操作同样返回原结果。"""
    conn = db.get_conn()
    row = _op_row(conn, operation_id)
    if row is None:
        raise HTTPException(404, "operation not found")
    result = json.loads(row["result_json"])
    result["operation_id"] = operation_id
    result["operation_type"] = row["op_type"]
    result["operation_state"] = row["state"]
    result["replay"] = True
    if row["op_type"] == "DEACTIVATE":
        lifecycle = conn.execute(
            "SELECT * FROM number_lifecycle WHERE operation_id=?", (operation_id,)
        ).fetchone()
        if lifecycle is not None:
            result["lifecycle_state"] = lifecycle["state"]
            result["reissue_at_clock"] = lifecycle["reissue_at_clock"]
    return result


@app.post("/operations/{operation_id}/settle")
def settle_operation(operation_id: str) -> dict:
    """结果未知/重启后核清：按 operation_id 把另两个服务的事实追平。

    只做幂等推进，绝不改写已发生的分配、路由或在途通话：
      - 停用：交换机闸门应已落下（未落则补落，不会把闸门抬起）；
      - 再发放：帐务新分配已存在且交换机闸门已抬起才算完成，否则补做缺的那一步。
    """
    conn = db.get_conn()
    row = _op_row(conn, operation_id)
    if row is None:
        raise HTTPException(404, "operation not found")
    params = json.loads(row["params_json"])
    number = params["number"]

    if row["op_type"] == "DEACTIVATE":
        ss, sb = _switch_call("GET", f"/internal/allocations/{number}")
        if ss != 200:
            raise HTTPException(502, {"stage": "switch_query", "detail": sb})
        holding = any(
            h["operation_id"] == operation_id for h in sb.get("holds", [])
        )
        if not holding:
            ss, sb = _switch_call(
                "POST",
                "/internal/allocations",
                {
                    "number": number,
                    "allocation_id": params["allocation_id"],
                    "hold": True,
                    "effective_at_clock": params["effective_at_clock"],
                    "quarantine_seconds": params["quarantine_seconds"],
                    "operation_id": operation_id,
                },
            )
            if ss >= 400:
                raise HTTPException(ss, {"stage": "switch_hold", "detail": sb})
        clock = _clock_now()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE number_lifecycle SET state=CASE WHEN ?>=reissue_at_clock"
                " THEN 'QUARANTINED' ELSE state END WHERE operation_id=?"
                " AND state='ACTIVE'",
                (clock, operation_id),
            )
            _record_op(conn, operation_id, "DEACTIVATE", params,
                       {"operation_id": operation_id, "number": number,
                        "operation_state": "SWITCH_OK"}, "SWITCH_OK")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return {"operation_id": operation_id, "settled": True,
                "clock_now": clock, "switch": sb}

    if row["op_type"] == "REISSUE":
        ls, lb = _ledger_call("GET", f"/allocations/{params['allocation_id']}")
        if ls != 200:
            ls2, lb2 = _ledger_call(
                "POST",
                "/allocations",
                {
                    "number": number,
                    "allocation_id": params["allocation_id"],
                    "account_id": params["new_account_id"],
                    "effective_at_clock": _clock_now(),
                    "operation_id": operation_id,
                    "label": "reissued allocation (settle)",
                },
            )
            if ls2 >= 400:
                raise HTTPException(ls2, {"stage": "ledger_allocation", "detail": lb2})
        ss, sb = _switch_call("GET", f"/internal/allocations/{number}")
        if ss != 200:
            raise HTTPException(502, {"stage": "switch_query", "detail": sb})
        released = any(
            h.get("reissue_operation_id") == operation_id and h["hold"] == "RELEASED"
            for h in sb.get("holds", [])
        )
        if not released:
            ss, sb = _switch_call(
                "POST",
                "/internal/allocations",
                {
                    "number": number,
                    "allocation_id": params["allocation_id"],
                    "hold": False,
                    "effective_at_clock": _clock_now(),
                    "operation_id": operation_id,
                },
            )
            if ss >= 400:
                raise HTTPException(ss, {"stage": "switch_release", "detail": sb})
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE number_lifecycle SET state='REISSUED',"
                " new_allocation_id=?, new_account_id=?,"
                " new_generation=COALESCE(?, new_generation), reissued_at=?"
                " WHERE number=? AND state IN ('ACTIVE','QUARANTINED','REISSUE_PENDING')",
                (params["allocation_id"], params["new_account_id"],
                 (sb or {}).get("generation"), _now_iso(), number),
            )
            if _op_row(conn, operation_id)["state"] != "REISSUED":
                _record_op(conn, operation_id, "REISSUE", params,
                           {"operation_id": operation_id, "number": number,
                            "state": "REISSUED",
                            "new_allocation_id": params["allocation_id"],
                            "new_account_id": params["new_account_id"]}, "REISSUED")
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        return {"operation_id": operation_id, "settled": True, "state": "REISSUED",
                "switch": sb}

    raise HTTPException(400, "unknown operation type")


@app.post("/clock/advance")
def advance_clock(req: NumberClockAdvanceReq) -> dict:
    """推进共用模拟时钟；到点的再发放闸门会同时自动抬起（幂等）。"""
    ss, sb = _switch_call("POST", "/contact-center/clock/advance",
                          {"to_seconds": req.to_seconds})
    if ss >= 400:
        raise HTTPException(ss, sb)
    return sb


@app.get("/clock")
def get_clock() -> dict:
    return {"clock_now": _clock_now()}
