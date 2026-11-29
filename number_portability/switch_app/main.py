"""交换机模拟器（独立数据库、独立 HTTP 服务）。

职责边界：
1. 固化每次呼叫选择的「运营商 + 接入点 + 路由代次」，确认阶段不重查归属、不改道；
2. 呼叫选择与整批切换在同一数据库上以 IMMEDIATE 事务串行化，先后明确；
3. 整批切换全成或全败，结果可按 switch_id 永久查询；
   EXECUTING（结果未知）不等于失败；
4. 不发送短信、不拨外部号码，接入点仅为路由标签；
5. 预付费计费：接通前必须向账务服务取得第一段授权；只有账务确认付得起才接通；
   推进时间前必须为将要进入的计费段取得足额资金，否则最多推进到已付段末秒并停机。
   交换机只通过 HTTP 调账务服务，绝不直接读写账务库；本地只保存「是否已同步」镜像。
"""
import uuid
from datetime import datetime, timezone
from typing import Optional

import httpx
from fastapi import FastAPI, HTTPException

from . import db
from .queue_helpers import (
    clock_now as _clock_now,
    ensure_clock_initialized,
    release_queue_seat as _release_queue_seat,
)
from .schemas import (
    AdvanceReq,
    ConfirmReq,
    ExecuteReq,
    HangupReq,
    InitialRoutesReq,
    SelectionReq,
    SwitchCreateReq,
)

LEDGER_URL = __import__("os").environ.get("LEDGER_URL", "http://127.0.0.1:8002")
BLOCK = 60

app = FastAPI(title="Switch Simulator (independent DB)", version="1.2")


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@app.on_event("startup")
def _startup() -> None:
    db.init_db()
    ensure_clock_initialized()


@app.get("/health")
def health() -> dict:
    return {"service": "switch", "status": "ok"}


# ---------------------------------------------------------------- 账务 HTTP 客户端

class LedgerUnavailable(Exception):
    pass


def _ledger_post(path: str, payload: dict) -> tuple[int, dict]:
    """真实 HTTP 调用账务服务。网络异常向上抛，调用方决定「结果未知」如何处理。"""
    try:
        with httpx.Client(base_url=LEDGER_URL, timeout=5) as client:
            resp = client.post(path, json=payload)
    except httpx.HTTPError as exc:
        raise LedgerUnavailable(f"ledger unreachable: {exc}") from exc
    try:
        body = resp.json()
    except ValueError:
        body = {"raw": resp.text}
    return resp.status_code, body


def _ledger_get(path: str) -> tuple[int, dict]:
    try:
        with httpx.Client(base_url=LEDGER_URL, timeout=5) as client:
            resp = client.get(path)
    except httpx.HTTPError as exc:
        raise LedgerUnavailable(f"ledger unreachable: {exc}") from exc
    try:
        body = resp.json()
    except ValueError:
        body = {"raw": resp.text}
    return resp.status_code, body


def _update_billing(call_id: str, **fields) -> None:
    if not fields:
        return
    cols = ", ".join(f"{k}=?" for k in fields)
    vals = list(fields.values()) + [call_id]
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(f"UPDATE calls SET {cols} WHERE call_id=?", vals)
        conn.commit()
    except Exception:
        conn.rollback()
        raise


def _call_brief(row) -> dict:
    return {
        "call_id": row["call_id"],
        "number": row["number"],
        "carrier": row["carrier"],
        "endpoint": row["endpoint"],
        "generation": row["generation"],
        "call_status": row["status"],
        "elapsed_seconds": row["elapsed_seconds"],
        "billing_status": row["billing_status"],
        "billing_sync": row["billing_sync"],
        "ledger_authorized_seconds": row["ledger_authorized_seconds"],
        "ledger_charged_amount": row["ledger_charged_amount"],
        "ledger_note": row["ledger_note"],
        "switch_pending": row["switch_pending"],
        "selected_at": row["selected_at"],
        "confirmed_at": row["confirmed_at"],
        "ended_at": row["ended_at"],
        "reason": row["reason"],
        "queue_endpoint": row["queue_endpoint"],
        "queue_state": row["queue_state"],
        "enqueue_seq": row["enqueue_seq"],
    }


# ---------------------------------------------------------------- 初始路由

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


# ---------------------------------------------------------------- 呼叫选择（阶段一）

@app.post("/calls/select")
def select_call(req: SelectionReq) -> dict:
    conn = db.get_conn()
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
        # 接入点登记了客服队列则入队等待坐席；否则沿用原接听方式（queue_state=NONE）。
        # 来电以选择瞬间固化的接入点决定是否入队；号码携转后新选路的来电才用新接入点。
        queue = conn.execute(
            "SELECT endpoint, invite_ttl_sec FROM call_queues WHERE endpoint=?",
            (route["endpoint"],),
        ).fetchone()
        if queue is not None:
            seq_row = conn.execute(
                "SELECT COALESCE(MAX(enqueue_seq),0)+1 AS next_seq FROM calls"
                " WHERE queue_endpoint IS NOT NULL"
            ).fetchone()
            enqueue_seq = seq_row["next_seq"]
            conn.execute(
                "INSERT INTO calls(call_id,number,carrier,endpoint,generation,status,"
                "switch_pending,selected_at,queue_endpoint,queue_state,enqueue_seq)"
                " VALUES(?,?,?,?,?,?,?,?,?, 'QUEUED', ?)",
                (
                    call_id,
                    req.number,
                    route["carrier"],
                    route["endpoint"],
                    route["generation"],
                    "PENDING",
                    pending["switch_id"] if pending else None,
                    _now(),
                    queue["endpoint"],
                    enqueue_seq,
                ),
            )
            queued = True
        else:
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
            queued = False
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
        "queued": queued,
        "queue_state": "QUEUED" if queued else "NONE",
        "enqueue_seq": enqueue_seq if queued else None,
    }


# ---------------------------------------------------------------- 呼叫接通（阶段二）

@app.post("/calls/{call_id}/confirm")
def confirm_call(call_id: str, req: ConfirmReq) -> dict:
    """普通确认入口：入队来电必须经坐席接受，不能用本接口绕过排队。"""
    conn = db.get_conn()
    call = conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()
    if call is None:
        raise HTTPException(404, "call not found")
    if call["queue_state"] in ("QUEUED", "RINGING"):
        raise HTTPException(
            409,
            {
                "error": "agent_accept_required",
                "call_id": call_id,
                "queue_state": call["queue_state"],
                "note": "queued call can only be connected after an agent accepts an invitation",
            },
        )
    return _confirm_core(call_id, req, via_agent=False)


def _confirm_core(call_id: str, req: ConfirmReq, *, via_agent: bool) -> dict:
    """接通/拒接的既有实现（坐席接受邀请后复用同一条预付费接通路径）。

    接通前先向账务服务申请第一段授权：
      - 账户已启用且付不起 -> 呼叫失败（不接通、不收费）；
      - 账户未启用/号码未绑定 -> 不计费放行；
      - 授权结果未知 -> 不接通，保持 PENDING，可安全重试（账务按 call_id 幂等）。
    确认阶段绝不重查 routes，运营商/接入点/代次全部来自选择时固化值。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        call = conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()
        if call is None:
            conn.rollback()
            raise HTTPException(404, "call not found")
        if call["status"] == "CONNECTED":
            conn.rollback()
            return {**_call_brief(call), "idempotent": True}
        if call["status"] not in ("PENDING",):
            conn.rollback()
            raise HTTPException(409, f"call already terminal: {call['status']}")
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise

    if not req.accept:
        conn = db.get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE calls SET status='FAILED', reason=?, confirmed_at=?,"
                " ended_at=?, billing_sync='SYNCED' WHERE call_id=?",
                (req.reason, _now(), _now(), call_id),
            )
            _release_queue_seat(conn, call_id)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        # 未接通不收费：若账务曾建过授权（如上次未知结果），撤销它
        try:
            _ledger_post("/calls/cancel", {"call_id": call_id})
        except LedgerUnavailable:
            _update_billing(call_id, billing_sync="CANCEL_PENDING")
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        return {**_call_brief(row), "billed": False, "note": "not connected; no charge"}

    # ---- 接通前：第一段资金授权（真实 HTTP，账务独占判断）
    authorize = {
        "call_id": call_id,
        "number": call["number"],
        "carrier": call["carrier"],
        "switch_endpoint": call["endpoint"],
        "generation": call["generation"],
        "target_seconds": BLOCK,
    }
    try:
        status, body = _ledger_post("/calls/authorize", authorize)
    except LedgerUnavailable as exc:
        _update_billing(
            call_id,
            billing_status="AUTHORIZE_UNKNOWN",
            billing_sync="AUTHORIZE_PENDING",
            ledger_note=str(exc),
        )
        raise HTTPException(
            503,
            {
                "error": "authorize_outcome_unknown",
                "call_id": call_id,
                "detail": f"billing authorization outcome unknown; "
                          f"call kept PENDING for safe retry: {exc}",
            },
        ) from exc

    if status == 402 or (status == 200 and body.get("authorized") is False):
        conn = db.get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE calls SET status='FAILED', reason=?, confirmed_at=?, ended_at=?,"
                " billing_status='DENIED', billing_sync='SYNCED', ledger_note=? "
                "WHERE call_id=?",
                (
                    "insufficient_funds_for_first_block",
                    _now(),
                    _now(),
                    str(body.get("detail") or body.get("reason") or "denied"),
                    call_id,
                ),
            )
            _release_queue_seat(conn, call_id)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        return {
            **_call_brief(row),
            "billed": True,
            "authorized": False,
            "note": "insufficient funds for first block; call not connected, no charge",
            "ledger": body,
        }
    if status >= 400:
        # 其他账务错误：不接通，保持 PENDING
        _update_billing(
            call_id,
            billing_status="AUTHORIZE_UNKNOWN",
            billing_sync="AUTHORIZE_PENDING",
            ledger_note=str(body),
        )
        raise HTTPException(502, f"ledger rejected authorization: {body}")

    if req.simulate_lost_authorize_reply:
        # 账务已落授权，但回复没到交换机手里：呼叫保持 PENDING，资金已被占用。
        # 结果未知不能当成没发生；重试同一 call_id 由账务幂等处理，不会重复授权。
        _update_billing(
            call_id,
            billing_status="AUTHORIZE_UNKNOWN",
            billing_sync="AUTHORIZE_PENDING",
            ledger_note="simulated lost authorize reply; ledger may already hold funds",
        )
        raise HTTPException(
            503,
            {
                "error": "authorize_reply_lost_after_processing",
                "call_id": call_id,
                "note": "ledger may have authorized; call kept PENDING; safe to retry",
            },
        )

    billed = bool(body.get("billed", True))
    ledger_charged = 0
    connect_pending = False
    can_extend = True
    billed_seconds = int(body.get("authorized_seconds") or 0)
    if billed:
        try:
            cstatus, cbody = _ledger_post("/calls/connect", {"call_id": call_id})
            if cstatus >= 400:
                connect_pending = True
                _update_billing(
                    call_id,
                    billing_status="CONNECT_PENDING",
                    billing_sync="CONNECT_PENDING",
                    ledger_note=str(cbody),
                )
            else:
                billed = bool(cbody.get("billed", True))
                ledger_charged = int(cbody.get("charged_amount") or 0)
                billed_seconds = int(cbody.get("billed_seconds") or billed_seconds)
                # 仅供观察：账户是否还能预付下一段。不得据此提前伪造未来时长；
                # 真正停机只发生在「推进到已付段末秒」时。
                can_extend = not bool(cbody.get("stop"))
        except LedgerUnavailable as exc:
            # 授权已确认，接通是安全的；账务会在核清时补记接通
            connect_pending = True
            _update_billing(
                call_id,
                billing_status="CONNECT_PENDING",
                billing_sync="CONNECT_PENDING",
                ledger_note=str(exc),
            )

    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE calls SET status='CONNECTED', confirmed_at=?, reason=?,"
            " billing_status=?, billing_sync=?, ledger_authorized_seconds=?,"
            " ledger_charged_amount=? WHERE call_id=?",
            (
                _now(),
                req.reason,
                "BILLED" if billed else "UNBILLED",
                "CONNECT_PENDING" if connect_pending else "SYNCED",
                billed_seconds,
                ledger_charged,
                call_id,
            ),
        )
        # 坐席接受后即占用席位；CONNECTED 后仍由该坐席处理，直到失败/停话/挂机才释放
        conn.execute(
            "UPDATE calls SET queue_state='ACCEPTED' WHERE call_id=?"
            " AND queue_endpoint IS NOT NULL AND queue_state IN ('RINGING','ACCEPTED')",
            (call_id,),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    if req.drop_billing_reply:
        # 演练：交换机已接通并已拿到授权，但「接入确认回复」在返回途中丢失
        raise HTTPException(
            504,
            {
                "error": "reply_lost_after_processing",
                "call_id": call_id,
                "note": "switch already CONNECTED; caller must query/reconcile",
            },
        )
    return {
        **_call_brief(row),
        "billed": billed,
        "authorized": True,
        "billed_seconds": billed_seconds,
        "can_extend": can_extend,
    }


# ---------------------------------------------------------------- 推进时间（代替真实时钟）

@app.post("/calls/{call_id}/advance")
def advance_call(call_id: str, req: AdvanceReq) -> dict:
    """把呼叫的累计通话秒数推进到 X 秒（模拟时间流逝）。

    纪律：
    - 只能推进已接通（CONNECTED）的呼叫；重复或更小的目标不重复消耗；
    - 进入下一计费段之前，必须先向账务取得该段的足额资金授权；
    - 资金不足：最多推进到已付段末秒，然后自动结束呼叫 —— 未付费时长绝不先发生。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        call = conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()
        if call is None:
            conn.rollback()
            raise HTTPException(404, "call not found")
        if call["status"] != "CONNECTED":
            conn.rollback()
            raise HTTPException(
                409, f"only CONNECTED call can advance, got {call['status']}"
            )
        if req.to_seconds <= call["elapsed_seconds"]:
            conn.rollback()
            return {
                **_call_brief(call),
                "advanced": False,
                "charged": False,
                "note": "target not greater than current elapsed; nothing consumed",
            }
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise

    elapsed = call["elapsed_seconds"]
    target = req.to_seconds

    # 未计费接通（号码未绑账户/账户未启用）：时间可以自由推进，不调用账务
    if call["billing_status"] == "UNBILLED":
        conn = db.get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE calls SET elapsed_seconds=? WHERE call_id=?", (target, call_id)
            )
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        return {
            **_call_brief(row),
            "advanced": True,
            "charged": False,
            "note": "call is unbilled; time advanced without ledger",
        }

    # ---- 先为将要进入的时间取得授权（真实 HTTP；结果未知则绝不先走时间）
    try:
        status, body = _ledger_post(
            "/calls/authorize",
            {
                "call_id": call_id,
                "number": call["number"],
                "carrier": call["carrier"],
                "switch_endpoint": call["endpoint"],
                "generation": call["generation"],
                "target_seconds": target,
            },
        )
    except LedgerUnavailable as exc:
        _update_billing(call_id, billing_sync="AUTHORIZE_PENDING", ledger_note=str(exc))
        raise HTTPException(
            503,
            f"billing authorization outcome unknown; call not advanced: {exc}",
        ) from exc
    if status == 409 and (body.get("ended") or body.get("detail", {}).get("ended")):
        # 账务侧已结束（例如挂机回复丢失后核清过）：交换机不得复活，按已结束收口
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        conn = db.get_conn()
        conn.execute("BEGIN IMMEDIATE")
        try:
            conn.execute(
                "UPDATE calls SET status='HUNG_UP', ended_at=COALESCE(ended_at,?),"
                " reason=COALESCE(reason,'ended at ledger'), billing_sync='SYNCED'"
                " WHERE call_id=? AND status='CONNECTED'",
                (_now(), call_id),
            )
            _release_queue_seat(conn, call_id)
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        return {
            **_call_brief(row),
            "advanced": False,
            "stopped": True,
            "reason": "ledger reports call already ended; not resurrected",
        }
    if status >= 400:
        _update_billing(call_id, billing_sync="AUTHORIZE_PENDING", ledger_note=str(body))
        raise HTTPException(502, f"ledger rejected advance authorization: {body}")

    authorized_seconds = int(body.get("authorized_seconds") or 0)
    allowed = min(target, authorized_seconds)
    if allowed <= elapsed:
        # 连一秒都付不起：立即结束，保持累计秒数不变（未付费时长不发生）
        return _stop_unpaid(call, elapsed, "insufficient_funds_for_next_block", body)

    if allowed < target:
        # 只能走到已付段末秒，随后停机
        return _stop_unpaid(call, allowed, "insufficient_funds_for_next_block", body,
                            target_requested=target)

    # ---- 资金已足额：先推进时间，再上报用量
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE calls SET elapsed_seconds=?, ledger_authorized_seconds=?,"
            " ledger_charged_amount=COALESCE(?, ledger_charged_amount) WHERE call_id=?",
            (target, authorized_seconds,
             body.get("call", {}).get("charged_amount"), call_id),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise

    if req.simulate_lost_usage:
        _update_billing(
            call_id,
            billing_status="BILLED",
            billing_sync="USAGE_LOST",
            ledger_authorized_seconds=authorized_seconds,
            ledger_note="simulated lost usage notification",
        )
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        return {
            **_call_brief(row),
            "advanced": True,
            "charged": True,
            "simulated_lost_usage": True,
            "requested_seconds": target,
        }

    try:
        ustatus, ubody = _ledger_post(
            "/calls/usage",
            {"call_id": call_id, "switch_seconds": target, "report_id": f"{call_id}:{target}"},
        )
        if ustatus >= 400:
            _update_billing(call_id, billing_sync="USAGE_PENDING",
                            ledger_note=str(ubody), billing_status="BILLED")
        else:
            _update_billing(
                call_id,
                billing_status="BILLED",
                billing_sync="SYNCED",
                ledger_authorized_seconds=int(
                    ubody.get("authorized_seconds") or authorized_seconds
                ),
                ledger_charged_amount=int(
                    ubody.get("charged_amount") or 0
                ),
            )
            if req.drop_usage_reply:
                raise HTTPException(
                    504,
                    {
                        "error": "usage_reply_lost_after_processing",
                        "call_id": call_id,
                        "elapsed_seconds": target,
                        "note": "usage was reported; reply lost in transit",
                    },
                )
            if ubody.get("stop"):
                # 账务说「下一段付不起」：已发生的时间保留，呼叫停在这里收口
                row = db.get_conn().execute(
                    "SELECT * FROM calls WHERE call_id=?", (call_id,)
                ).fetchone()
                return _finalize_stop(
                    row, ubody.get("billed_seconds") or target,
                    ubody.get("reason") or "insufficient_funds_for_next_block",
                )
    except LedgerUnavailable as exc:
        _update_billing(call_id, billing_sync="USAGE_PENDING", ledger_note=str(exc))

    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    return {
        **_call_brief(row),
        "advanced": True,
        "charged": True,
        "requested_seconds": target,
        "billed_seconds": _ceil(target),
    }


def _ceil(seconds: int) -> int:
    return max(1, (seconds + BLOCK - 1) // BLOCK) * BLOCK


def _finalize_stop(call, paid_seconds: int, reason: str) -> dict:
    """时间已推进到 paid_seconds 且费用已知：结束呼叫并向账务结算。

    这里绝不回退已发生的秒数；只保证「不再往前推进」。
    """
    call_id = call["call_id"]
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE calls SET status='HUNG_UP', reason=?, ended_at=?,"
            " billing_status='BILLED' WHERE call_id=? AND status='CONNECTED'",
            (reason, _now(), call_id),
        )
        _release_queue_seat(conn, call_id)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    try:
        hstatus, hbody = _ledger_post(
            "/calls/hangup",
            {"call_id": call_id, "switch_seconds": call["elapsed_seconds"],
             "report_id": f"{call_id}:auto-stop"},
        )
        if hstatus < 400:
            _update_billing(
                call_id, billing_sync="SYNCED",
                ledger_charged_amount=int(hbody.get("charged_amount") or 0),
                ledger_note=f"auto-stopped: {reason}",
            )
        else:
            _update_billing(call_id, billing_sync="HANGUP_PENDING",
                            ledger_note=str(hbody))
    except LedgerUnavailable as exc:
        _update_billing(call_id, billing_sync="HANGUP_PENDING", ledger_note=str(exc))
    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    return {
        **_call_brief(row),
        "advanced": True,
        "charged": True,
        "stopped": True,
        "reason": reason,
        "billed_seconds": paid_seconds,
    }


def _stop_unpaid(call, elapsed: int, reason: str, ledger_body: dict,
                 target_requested: Optional[int] = None) -> dict:
    """把呼叫推进到已付段末秒并自动结束。未付费时长不发生。"""
    call_id = call["call_id"]
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "UPDATE calls SET elapsed_seconds=?, status='HUNG_UP', reason=?,"
            " ended_at=?, ledger_authorized_seconds=?,"
            " ledger_charged_amount=COALESCE(?, ledger_charged_amount),"
            " billing_status='BILLED' WHERE call_id=?",
            (
                elapsed,
                reason,
                _now(),
                int(ledger_body.get("authorized_seconds") or 0),
                ledger_body.get("call", {}).get("charged_amount"),
                call_id,
            ),
        )
        _release_queue_seat(conn, call_id)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    sync_note = None
    try:
        ustatus, ubody = _ledger_post(
            "/calls/usage",
            {"call_id": call_id, "switch_seconds": elapsed,
             "report_id": f"{call_id}:{elapsed}:stop"},
        )
        hstatus, hbody = _ledger_post(
            "/calls/hangup",
            {"call_id": call_id, "switch_seconds": elapsed,
             "report_id": f"{call_id}:stop-hangup"},
        )
        if ustatus < 400 and hstatus < 400:
            _update_billing(
                call_id,
                billing_sync="SYNCED",
                ledger_charged_amount=int(hbody.get("charged_amount") or 0),
                ledger_note="auto-stopped at paid boundary",
            )
        else:
            _update_billing(call_id, billing_sync="HANGUP_PENDING",
                            ledger_note=f"{ubody} / {hbody}")
    except LedgerUnavailable as exc:
        _update_billing(call_id, billing_sync="HANGUP_PENDING", ledger_note=str(exc))
        sync_note = str(exc)

    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    return {
        **_call_brief(row),
        "advanced": elapsed > call["elapsed_seconds"],
        "charged": True,
        "stopped": True,
        "reason": reason,
        "requested_seconds": target_requested,
        "billed_seconds": _ceil(elapsed),
        "paid_through_seconds": int(ledger_body.get("authorized_seconds") or 0),
        "ledger_sync_note": sync_note,
    }


# ---------------------------------------------------------------- 挂机

@app.post("/calls/{call_id}/hangup")
def hangup_call(call_id: str, req: Optional[HangupReq] = None) -> dict:
    """正常挂机：按交换机已发生的累计秒数结算。

    交换机先落自己的 HUNG_UP 事实，再通过真实 HTTP 让账务按同一秒数结算。
    账务不可达时保留 HANGUP_PENDING，资金继续被占用，稍后可由 sync-billing 核清。
    """
    req = req or HangupReq()
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        call = conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()
        if call is None:
            conn.rollback()
            raise HTTPException(404, "call not found")
        if call["status"] == "HUNG_UP":
            conn.rollback()
            # 重复挂机：不重复扣费，必要时继续核清
            row = _sync_billing(call_id)
            if req.drop_reply:
                raise HTTPException(
                    504, {"error": "reply_lost_after_processing", "call_id": call_id}
                )
            return {**_call_brief(row or call), "idempotent": True}
        if call["status"] not in ("PENDING", "CONNECTED", "FAILED"):
            conn.rollback()
            raise HTTPException(409, f"call already terminal: {call['status']}")

        if call["status"] == "PENDING":
            # 等待/响铃中的来电挂机：从未接通、不收费，直接离队。
            # 若邀请已被接受但尚未接通（结果未知的间隙），先撤销账务可能存在的授权。
            conn.execute(
                "UPDATE calls SET status='HUNG_UP', ended_at=?, reason=?,"
                " billing_sync='SYNCED' WHERE call_id=?",
                (_now(), "caller_hangup", call_id),
            )
            conn.execute(
                "UPDATE invitations SET state='REVOKED', decided_clock=?, decided_at=?,"
                " note=COALESCE(note,'caller hung up before answer')"
                " WHERE call_id=? AND state='RINGING'",
                (_clock_now(conn), _now(), call_id),
            )
            _release_queue_seat(conn, call_id, closed=True)
            conn.commit()
            try:
                _ledger_post("/calls/cancel", {"call_id": call_id})
            except LedgerUnavailable:
                _update_billing(call_id, billing_sync="CANCEL_PENDING")
            row = db.get_conn().execute(
                "SELECT * FROM calls WHERE call_id=?", (call_id,)
            ).fetchone()
            return {**_call_brief(row), "settled_seconds": 0, "billed": False,
                    "note": "caller left the queue before connection; no charge"}

        elapsed = call["elapsed_seconds"]
        conn.execute(
            "UPDATE calls SET status='HUNG_UP', ended_at=?, reason=COALESCE(reason,?),"
            " billing_sync=? WHERE call_id=?",
            (
                _now(),
                "hung_up",
                "LOST_HANGUP" if req.simulate_lost_hangup else "HANGUP_PENDING",
                call_id,
            ),
        )
        _release_queue_seat(conn, call_id)
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise

    if req.simulate_lost_hangup:
        # 交换机已挂机，但账务从未收到挂机通知：账务侧的占用保留，等核清
        row = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        return {
            **_call_brief(row),
            "settled_seconds": elapsed,
            "notification_lost": True,
            "note": "switch HUNG_UP; ledger not notified (simulated loss)",
        }

    row = _sync_billing(call_id)
    if req.drop_reply:
        raise HTTPException(
            504,
            {
                "error": "hangup_reply_lost_after_processing",
                "call_id": call_id,
                "elapsed_seconds": elapsed,
                "note": "switch HUNG_UP; ledger settlement attempted; reply lost",
            },
        )
    row = row or db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    return {**_call_brief(row), "settled_seconds": elapsed}


# ---------------------------------------------------------------- 账务同步 / 核清

def _sync_billing(call_id: str):
    """把交换机已知事实补送给账务服务，幂等。供挂机、重启后核清、显式接口调用。"""
    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    if row is None or row["billing_status"] == "UNBILLED":
        return row
    try:
        if row["status"] == "HUNG_UP":
            hstatus, hbody = _ledger_post(
                "/calls/hangup",
                {"call_id": call_id, "switch_seconds": row["elapsed_seconds"],
                 "report_id": f"{call_id}:hangup-sync"},
            )
            if hstatus >= 400:
                _update_billing(call_id, billing_sync="HANGUP_PENDING",
                                ledger_note=str(hbody))
            else:
                _update_billing(
                    call_id, billing_sync="SYNCED", billing_status="BILLED",
                    ledger_charged_amount=int(hbody.get("charged_amount") or 0),
                    ledger_authorized_seconds=int(
                        hbody.get("call", {}).get("authorized_blocks", 0)
                        * BLOCK
                    ),
                )
        elif row["status"] == "CONNECTED":
            if row["billing_status"] in ("AUTHORIZE_UNKNOWN", "CONNECT_PENDING", ""):
                astatus, abody = _ledger_post(
                    "/calls/authorize",
                    {"call_id": call_id, "number": row["number"],
                     "carrier": row["carrier"], "switch_endpoint": row["endpoint"],
                     "generation": row["generation"], "target_seconds": BLOCK},
                )
                if astatus >= 400:
                    # 账务给出权威否定：付不起（402）或通话已结束（409）
                    ledger_ended = (
                        astatus == 409
                        and isinstance(abody, dict)
                        and (abody.get("ended") or abody.get("detail", {}).get("ended"))
                    )
                    return _force_terminal(call_id, abody, ledger_ended)
                _ledger_post("/calls/connect", {"call_id": call_id})
                _update_billing(call_id, billing_status="BILLED")
                row = db.get_conn().execute(
                    "SELECT * FROM calls WHERE call_id=?", (call_id,)
                ).fetchone()
            ustatus, ubody = _ledger_post(
                "/calls/usage",
                {"call_id": call_id, "switch_seconds": row["elapsed_seconds"],
                 "report_id": f"{call_id}:sync-{row['elapsed_seconds']}"},
            )
            if ustatus >= 400:
                _update_billing(call_id, billing_sync="USAGE_PENDING",
                                ledger_note=str(ubody))
            else:
                _update_billing(
                    call_id, billing_sync="SYNCED",
                    billing_status="BILLED",
                    ledger_authorized_seconds=int(ubody.get("authorized_seconds") or 0),
                    ledger_charged_amount=int(ubody.get("charged_amount") or 0),
                )
                if ubody.get("stop"):
                    # 账务说下一段付不起：交换机此刻收口到已付段末秒
                    row = db.get_conn().execute(
                        "SELECT * FROM calls WHERE call_id=?", (call_id,)
                    ).fetchone()
                    return _finalize_stop(
                        row, ubody.get("billed_seconds") or row["elapsed_seconds"],
                        ubody.get("reason") or "insufficient_funds_for_next_block",
                    )
        elif row["status"] == "FAILED":
            _ledger_post("/calls/cancel", {"call_id": call_id})
            _update_billing(call_id, billing_sync="SYNCED")
    except LedgerUnavailable as exc:
        _update_billing(call_id, ledger_note=str(exc))
        return row
    return db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()


def _force_terminal(call_id: str, reason: dict, ledger_ended: bool):
    """核清发现账务权威事实已终止该呼叫：交换机收口，绝不反向复活账务。

    - 账务明确「已结束」：本地标记 HUNG_UP，保留已发生的秒数，不再上报用量；
    - 账务明确「从未授权/拒付」：本地标记 FAILED，不产生费用。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        if ledger_ended:
            conn.execute(
                "UPDATE calls SET status='HUNG_UP', ended_at=COALESCE(ended_at,?),"
                " billing_status='BILLED', billing_sync='SYNCED', ledger_note=?"
                " WHERE call_id=? AND status='CONNECTED'",
                (_now(), "ledger ended call during reconcile", call_id),
            )
        else:
            conn.execute(
                "UPDATE calls SET status='FAILED', ended_at=?, elapsed_seconds=0,"
                " billing_status='DENIED', billing_sync='SYNCED', ledger_note=?"
                " WHERE call_id=? AND status='CONNECTED'",
                (_now(), str(reason), call_id),
            )
        _release_queue_seat(conn, call_id)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()


@app.post("/calls/{call_id}/sync-billing")
def sync_billing(call_id: str) -> dict:
    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "call not found")
    row = _sync_billing(call_id)
    return _call_brief(row)


@app.post("/maintenance/sync-billing")
def sync_all_billing() -> dict:
    """重启后核清所有未同步的呼叫（账务服务可能比交换机晚就绪）。"""
    rows = db.get_conn().execute(
        "SELECT call_id FROM calls WHERE billing_sync != 'SYNCED' ORDER BY selected_at"
    ).fetchall()
    results = []
    for r in rows:
        row = _sync_billing(r["call_id"])
        results.append(
            {"call_id": r["call_id"], "billing_sync": row["billing_sync"]}
        )
    return {"synced": results, "count": len(results)}


@app.get("/calls/{call_id}")
def get_call(call_id: str) -> dict:
    row = db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "call not found")
    return _call_brief(row)


# ---------------------------------------------------------------- 整批切换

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
        # 关键：已在途的呼叫仍保留自己固化的运营商/单价，切换不改写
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
        "in_flight_calls_note": "calls already selected keep their frozen carrier/price",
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


# ---------------------------------------------------------------- 查询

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
    return {"calls": [_call_brief(r) for r in rows]}


# ---------------------------------------------------------------- 客服排队路由
# 放在文件末尾导入：contact_center 单向依赖本模块已定义的 _confirm_core 等函数，
# 避免循环导入。
from .contact_center import router as _contact_center_router  # noqa: E402

app.include_router(_contact_center_router)
