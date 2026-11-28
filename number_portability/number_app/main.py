"""号码管理服务（独立数据库、独立 HTTP 服务）。

关键纪律：
- 本地数据库更新绝不等于交换机已切换；SWITCHING 期间归属保持旧运营商，
  只有核清到交换机 SUCCEEDED 事实后才改写归属；
- 取消意向不能倒写归属：结果未知时仅登记 cancel_intent，
  核清结果为成功则保留成功携转，为失败（或未切）才撤销；
- 未核清期间：旧方不能对同批号码发起另一份携转，新方接入点不能撤；
- 呼叫选择以交换机返回的权威代次结果为准并落盘，确认时不重查、不改道。
"""
import os
import uuid
from datetime import datetime, timezone

import httpx
from fastapi import FastAPI, HTTPException

from . import db
from .schemas import (
    CallSelectReq,
    CancelReq,
    EndpointPrepareReq,
    PortRequestReq,
    ReconcileReq,
    SeedReq,
)

SWITCH_BASE = os.environ.get("SWITCH_URL", "http://127.0.0.1:8001")

app = FastAPI(title="Number Portability Management (independent DB)", version="1.0")
client = httpx.Client(base_url=SWITCH_BASE, timeout=10)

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
    return HTTPException(exc.response.status_code, f"switch rejected: {detail}")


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

        # 校验 2：未核清期间，旧方不能对其中任一号码发起另一份携转
        for number in numbers:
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
    for key in ("drop_billing_reply", "simulate_lost_authorize_reply"):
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
