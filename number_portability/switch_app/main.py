"""交换机模拟器（独立数据库、独立 HTTP 服务）。

职责边界：
1. 固化每次呼叫选择的「运营商 + 接入点 + 路由代次」，确认阶段不重查归属、不改道；
2. 呼叫选择与整批切换在同一数据库上以 IMMEDIATE 事务串行化，先后明确；
3. 整批切换全成或全败，结果可按 switch_id 永久查询；
   EXECUTING（结果未知）不等于失败；
4. 不发送短信、不拨外部号码，接入点仅为路由标签。
"""
import uuid
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException

from . import db
from .schemas import (
    ConfirmReq,
    ExecuteReq,
    InitialRoutesReq,
    SelectionReq,
    SwitchCreateReq,
)

app = FastAPI(title="Switch Simulator (independent DB)", version="1.0")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@app.on_event("startup")
def _startup() -> None:
    db.init_db()


@app.get("/health")
def health() -> dict:
    return {"service": "switch", "status": "ok"}


# ---------- 初始路由（号码管理服务灌入种子归属） ----------

@app.post("/internal/routes")
def register_initial_routes(req: InitialRoutesReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        inserted, skipped = 0, 0
        for r in req.routes:
            exists = conn.execute(
                "SELECT 1 FROM routes WHERE number=?", (r.number,)
            ).fetchone()
            if exists:
                skipped += 1
                continue
            conn.execute(
                "INSERT INTO routes(number, carrier, endpoint, generation)"
                " VALUES(?,?,?,0)",
                (r.number, r.carrier, r.endpoint),
            )
            inserted += 1
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {"inserted": inserted, "skipped_existing": skipped}


# ---------- 呼叫：路由选择（阶段一） ----------

@app.post("/calls/select")
def select_call(req: SelectionReq) -> dict:
    conn = db.get_conn()
    # IMMEDIATE：与切换事务互斥，选择与切换谁先拿到事务谁为准
    conn.execute("BEGIN IMMEDIATE")
    try:
        route = conn.execute(
            "SELECT carrier, endpoint, generation FROM routes WHERE number=?",
            (req.number,),
        ).fetchone()
        if route is None:
            conn.rollback()
            raise HTTPException(404, f"number {req.number} not routed on this switch")

        pending = conn.execute(
            "SELECT s.switch_id FROM switch_orders s"
            " JOIN switch_order_numbers n ON n.switch_id=s.switch_id"
            " WHERE s.status='EXECUTING' AND n.number=? LIMIT 1",
            (req.number,),
        ).fetchone()

        call_id = "call-" + uuid.uuid4().hex
        conn.execute(
            "INSERT INTO calls(call_id,number,carrier,endpoint,generation,status,"
            "switch_pending,selected_at) VALUES(?,?,?,?,?,?,?,?)",
            (
                call_id,
                req.number,
                route["carrier"],
                route["endpoint"],
                route["generation"],
                "PENDING",
                pending["switch_id"] if pending else None,
                _now(),
            ),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "call_id": call_id,
        "number": req.number,
        "carrier": route["carrier"],
        "endpoint": route["endpoint"],
        "generation": route["generation"],
        "call_status": "PENDING",
        "switch_pending": pending["switch_id"] if pending else None,
    }


# ---------- 呼叫：接入确认（阶段二，只能确认选择时固化的接入点） ----------

@app.post("/calls/{call_id}/confirm")
def confirm_call(call_id: str, req: ConfirmReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        call = conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()
        if call is None:
            conn.rollback()
            raise HTTPException(404, "call not found")
        if call["status"] not in ("PENDING", "CONNECTED"):
            conn.rollback()
            raise HTTPException(409, f"call already terminal: {call['status']}")
        new_status = "CONNECTED" if req.accept else "FAILED"
        conn.execute(
            "UPDATE calls SET status=?, reason=?, confirmed_at=? WHERE call_id=?",
            (new_status, req.reason, _now(), call_id),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "call_id": call_id,
        "call_status": new_status,
        "carrier": call["carrier"],
        "endpoint": call["endpoint"],
        "generation": call["generation"],
    }


@app.post("/calls/{call_id}/hangup")
def hangup_call(call_id: str) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        call = conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()
        if call is None:
            conn.rollback()
            raise HTTPException(404, "call not found")
        if call["status"] != "CONNECTED":
            conn.rollback()
            raise HTTPException(409, f"only CONNECTED call can hang up, got {call['status']}")
        conn.execute(
            "UPDATE calls SET status='HUNG_UP', ended_at=? WHERE call_id=?",
            (_now(), call_id),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {"call_id": call_id, "call_status": "HUNG_UP"}


@app.get("/calls/{call_id}")
def get_call(call_id: str) -> dict:
    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "call not found")
    return dict(row)


# ---------- 整批切换：登记与执行（全成或全败） ----------

@app.post("/switches")
def create_switch(req: SwitchCreateReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        dup = conn.execute(
            "SELECT switch_id, status FROM switch_orders WHERE port_id=?", (req.port_id,)
        ).fetchone()
        if dup is not None:
            conn.rollback()
            raise HTTPException(409, f"port_id already submitted: switch {dup['switch_id']} ({dup['status']})")

        numbers = list(dict.fromkeys(req.numbers))
        for number in numbers:
            route = conn.execute(
                "SELECT carrier, endpoint, generation FROM routes WHERE number=?",
                (number,),
            ).fetchone()
            if route is None:
                conn.rollback()
                raise HTTPException(404, f"number {number} not routed")
            if route["carrier"] != req.carrier_from:
                conn.rollback()
                raise HTTPException(
                    409,
                    f"number {number} current carrier {route['carrier']} != {req.carrier_from}",
                )
            inflight = conn.execute(
                "SELECT s.switch_id FROM switch_orders s"
                " JOIN switch_order_numbers n ON n.switch_id=s.switch_id"
                " WHERE s.status='EXECUTING' AND n.number=?",
                (number,),
            ).fetchone()
            if inflight is not None:
                conn.rollback()
                raise HTTPException(
                    409, f"number {number} already in executing switch {inflight['switch_id']}"
                )

        switch_id = "sw-" + uuid.uuid4().hex
        conn.execute(
            "INSERT INTO switch_orders(switch_id,port_id,carrier_from,carrier_to,"
            "endpoint,status,created_at) VALUES(?,?,?,?,?,'EXECUTING',?)",
            (
                switch_id,
                req.port_id,
                req.carrier_from,
                req.carrier_to,
                req.endpoint,
                _now(),
            ),
        )
        conn.executemany(
            "INSERT INTO switch_order_numbers(switch_id,number) VALUES(?,?)",
            [(switch_id, n) for n in numbers],
        )
        # 注意：此刻不更新 routes —— 数据库登记不等于已经切换
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "switch_id": switch_id,
        "port_id": req.port_id,
        "status": "EXECUTING",
        "numbers": numbers,
    }


@app.post("/switches/{switch_id}/execute")
def execute_switch(switch_id: str, req: ExecuteReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        order = conn.execute(
            "SELECT * FROM switch_orders WHERE switch_id=?", (switch_id,)
        ).fetchone()
        if order is None:
            conn.rollback()
            raise HTTPException(404, "switch order not found")
        if order["status"] != "EXECUTING":
            conn.rollback()
            raise HTTPException(409, f"switch already decided: {order['status']}")

        numbers = [
            r["number"]
            for r in conn.execute(
                "SELECT number FROM switch_order_numbers WHERE switch_id=? ORDER BY number",
                (switch_id,),
            ).fetchall()
        ]

        if req.outcome == "succeed":
            # 整批原子生效：全部号码在同一事务内推进到新一代次
            max_gen = conn.execute("SELECT COALESCE(MAX(generation),0) g FROM routes").fetchone()["g"]
            gen_new = max_gen + 1
            conn.executemany(
                "UPDATE routes SET carrier=?, endpoint=?, generation=? WHERE number=?",
                [(order["carrier_to"], order["endpoint"], gen_new, n) for n in numbers],
            )
            new_status, gen_value, reason = "SUCCEEDED", gen_new, req.reason
        else:
            new_status, gen_value, reason = "FAILED", None, req.reason

        conn.execute(
            "UPDATE switch_orders SET status=?, gen_new=?, reason=?, decided_at=?"
            " WHERE switch_id=?",
            (new_status, gen_value, reason, _now(), switch_id),
        )
        # 切换后新选择的呼叫不再带 switch_pending；历史呼叫的固化代次不变
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise

    # 事务提交后再做真实 HTTP 回调；回调失败不影响交换机已落盘的事实
    callback_error: Optional[str] = None
    if req.notify_url:
        try:
            with httpx.Client(timeout=5) as client:
                client.post(
                    req.notify_url,
                    json={
                        "switch_id": switch_id,
                        "port_id": order["port_id"],
                        "status": new_status,
                        "generation": gen_value,
                        "reason": reason,
                    },
                )
        except Exception as exc:  # 演练网络故障：调用方可按 switch_id 拉取核清
            callback_error = str(exc)

    return {
        "switch_id": switch_id,
        "port_id": order["port_id"],
        "status": new_status,
        "generation": gen_value,
        "numbers": numbers,
        "callback_error": callback_error,
    }


@app.get("/switches/{switch_id}")
def get_switch(switch_id: str) -> dict:
    conn = db.get_conn()
    order = conn.execute(
        "SELECT * FROM switch_orders WHERE switch_id=?", (switch_id,)
    ).fetchone()
    if order is None:
        raise HTTPException(404, "switch order not found")
    numbers = [
        r["number"]
        for r in conn.execute(
            "SELECT number FROM switch_order_numbers WHERE switch_id=?", (switch_id,)
        ).fetchall()
    ]
    result = dict(order)
    result["generation"] = result.pop("gen_new")
    result["numbers"] = numbers
    return result


@app.get("/switches/by-port/{port_id}")
def get_switch_by_port(port_id: str) -> dict:
    row = db.get_conn().execute(
        "SELECT switch_id FROM switch_orders WHERE port_id=?", (port_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "no switch order for this port request")
    return get_switch(row["switch_id"])


# ---------- 查询：代次、呼叫、接入点退役 ----------

@app.get("/routes/generations")
def generations() -> dict:
    rows = db.get_conn().execute(
        "SELECT generation, carrier, endpoint, COUNT(*) AS number_count"
        " FROM routes GROUP BY generation, carrier, endpoint"
        " ORDER BY generation"
    ).fetchall()
    return {"generations": [dict(r) for r in rows]}


@app.get("/endpoints/retire-check")
def retire_check(endpoint: Optional[str] = None) -> dict:
    """接入点可退役条件：无 PENDING/CONNECTED 呼叫占用，且不再是任何号码的当前路由。"""
    conn = db.get_conn()
    sql = (
        "SELECT DISTINCT endpoint FROM calls"
        " UNION SELECT DISTINCT endpoint FROM routes"
    )
    endpoints = [r["endpoint"] for r in conn.execute(sql).fetchall()]
    if endpoint:
        endpoints = [endpoint]
    report = []
    for ep in endpoints:
        busy = conn.execute(
            "SELECT COUNT(*) c FROM calls WHERE endpoint=? AND status IN ('PENDING','CONNECTED')",
            (ep,),
        ).fetchone()["c"]
        current = conn.execute(
            "SELECT COUNT(*) c FROM routes WHERE endpoint=?", (ep,)
        ).fetchone()["c"]
        report.append(
            {
                "endpoint": ep,
                "active_calls": busy,
                "numbers_currently_routed": current,
                "retirable": busy == 0 and current == 0,
            }
        )
    return {"endpoints": report}


@app.get("/calls")
def list_calls(status: Optional[str] = None, generation: Optional[int] = None) -> dict:
    sql = "SELECT * FROM calls WHERE 1=1"
    params: list = []
    if status:
        sql += " AND status=?"
        params.append(status)
    if generation is not None:
        sql += " AND generation=?"
        params.append(generation)
    sql += " ORDER BY selected_at"
    rows = db.get_conn().execute(sql, params).fetchall()
    return {"calls": [dict(r) for r in rows]}
