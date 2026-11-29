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
    AllocationBindReq,
    AllocationClockReq,
    AllocationMirrorReq,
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
        "allocation_id": row["allocation_id"],
        "allocation_frozen": bool(row["allocation_frozen"]),
    }


# ---------------------------------------------------------------- 号码回收闸门
#
# 停用生效 = 这个号码的闸门落下；再发放生效 = 闸门抬起并把路由/分配指向新一代。
# 闸门与路由、分配镜像都落在交换机自己的 SQLite，选择呼叫时在同一 IMMEDIATE
# 事务里判定，因此「停用生效到再发放生效之间两条入口都不能新建呼叫」,
# 而其他号码完全不受影响（没有全局锁，也没有全局阻塞）。
# 在途呼叫在选择时已固化 allocation_id，闸门落下/抬起都不改写它的分配。


def _effective_hold(conn, number: str):
    """该号码当前生效的闸门（没有则 None）。"""
    now_sec = _clock_now(conn)
    return conn.execute(
        "SELECT * FROM number_holds WHERE number=? AND state='ACTIVE'"
        " AND effective_clock<=?",
        (number, now_sec),
    ).fetchone()


def _auto_apply_releases(conn) -> list[str]:
    """把已到点的再发放闸门自动抬起（调用方持有事务）。

    幂等：重复调用不会重复抬闸，也不会改写任何在途呼叫的分配。
    返回本次抬闸的 operation_id 列表。
    """
    now_sec = _clock_now(conn)
    due = conn.execute(
        "SELECT * FROM number_holds WHERE state='ACTIVE' AND new_allocation_id IS NOT NULL"
        " AND reissue_at_clock IS NOT NULL AND reissue_at_clock<=?"
        " ORDER BY reissue_at_clock, operation_id",
        (now_sec,),
    ).fetchall()
    released = []
    for hold in due:
        # 再发放生效：路由进入新一代（接入点沿用停用前的那一个，只有代次前进）
        conn.execute(
            "UPDATE routes SET generation=generation+1 WHERE number=?",
            (hold["number"],),
        )
        gen_row = conn.execute(
            "SELECT generation FROM routes WHERE number=?", (hold["number"],)
        ).fetchone()
        generation = gen_row["generation"] if gen_row else None
        conn.execute(
            "UPDATE number_holds SET state='RELEASED', released_clock=?, released_at=?,"
            " generation=? WHERE operation_id=? AND state='ACTIVE'",
            (now_sec, _now(), generation, hold["operation_id"]),
        )
        conn.execute(
            "UPDATE number_allocations SET allocation_id=?, bound_at=?, operation_id=?"
            " WHERE number=?",
            (hold["new_allocation_id"], _now(), hold["reissue_operation_id"],
             hold["number"]),
        )
        released.append(hold["operation_id"])
    return released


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
        # 到点的再发放先抬闸：闸门、路由、分配三者在同一事务内一起生效
        _auto_apply_releases(conn)
        route = conn.execute(
            "SELECT carrier, endpoint, generation FROM routes WHERE number=?",
            (req.number,),
        ).fetchone()
        if route is None:
            conn.rollback()
            raise HTTPException(404, f"number {req.number} not routed on this switch")

        # 停用闸门：该号码在停用生效后、再发放生效前不能新建呼叫
        hold = _effective_hold(conn, req.number)
        if hold is not None:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "number_not_in_service",
                    "number": req.number,
                    "operation_id": hold["operation_id"],
                    "hold_since_clock": hold["effective_clock"],
                    "reissue_at_clock": hold["reissue_at_clock"],
                    "note": "number is stopped/quarantined; no new call can be created"
                            " on either entry point until it is reissued",
                },
            )

        pending = conn.execute(
            "SELECT s.switch_id FROM switch_orders s"
            " JOIN switch_order_numbers n ON n.switch_id=s.switch_id"
            " WHERE s.status='EXECUTING' AND n.number=? LIMIT 1",
            (req.number,),
        ).fetchone()

        # 选择瞬间绑定分配：闸门落下期间（隔离中）冻结当前分配（旧分配或未绑定），
        # 之后即使号码已再发放，这通在途电话也继续按旧分配办理。
        alloc = conn.execute(
            "SELECT allocation_id FROM number_allocations WHERE number=?",
            (req.number,),
        ).fetchone()
        allocation_id = alloc["allocation_id"] if alloc else None
        frozen = 0

        call_id = "call-" + uuid.uuid4().hex
        # 接入点登记了客服队列则入队等待坐席；否则沿用原接听方式（queue_state=NONE）。
        # 来电以选择瞬间固化的接入点决定是否入队；号码携转后新选路的来电才用新接入点。
        queue = conn.execute(
            "SELECT endpoint, invite_ttl_sec FROM call_queues WHERE endpoint=?",
            (route["endpoint"],),
        ).fetchone()
        enqueue_seq = None
        if queue is not None:
            seq_row = conn.execute(
                "SELECT COALESCE(MAX(enqueue_seq),0)+1 AS next_seq FROM calls"
                " WHERE queue_endpoint IS NOT NULL"
            ).fetchone()
            enqueue_seq = seq_row["next_seq"]
            queued = True
        else:
            queued = False
        conn.execute(
            "INSERT INTO calls(call_id,number,carrier,endpoint,generation,status,"
            "switch_pending,selected_at,queue_endpoint,queue_state,enqueue_seq,"
            " allocation_id,allocation_frozen)"
            " VALUES(?,?,?,?,?,?,?,?,?,?,?,?,0)",
            (
                call_id,
                req.number,
                route["carrier"],
                route["endpoint"],
                route["generation"],
                "PENDING",
                pending["switch_id"] if pending else None,
                _now(),
                queue["endpoint"] if queue is not None else None,
                "QUEUED" if queued else "NONE",
                enqueue_seq,
                allocation_id,
            ),
        )
        # 冻结标记取本通呼叫自己的分配：闸门落下且它绑定的正是这次停用的旧分配，
        # 此后不再重查分配（号码再发放也改不了它）；若它当时未绑定任何分配，
        # 说明旧分配从未有账户，永远按未绑定处理。
        if allocation_id is not None:
            frozen = 1 if conn.execute(
                "SELECT 1 FROM number_holds WHERE number=? AND state='ACTIVE'"
                " AND allocation_id=? AND effective_clock<=?",
                (req.number, allocation_id, _clock_now(conn)),
            ).fetchone() else 0
        conn.execute(
            "UPDATE calls SET allocation_frozen=? WHERE call_id=?",
            (frozen, call_id),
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
        "queued": queued,
        "queue_state": "QUEUED" if queued else "NONE",
        "enqueue_seq": enqueue_seq if queued else None,
        "allocation_id": allocation_id,
        "allocation_frozen": bool(frozen),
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
        # 选择时固化的分配：号码再发放也不影响这通在途电话的账户
        "allocation_id": call["allocation_id"],
    }
    if req.simulate_ledger_clock_unavailable:
        authorize["simulate_clock_unavailable"] = True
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
    # 账务解析/采纳的分配：落在交换机镜像里，核清与查询都能看到
    effective_alloc = body.get("allocation_id")
    if effective_alloc:
        # 冻结的呼叫：账务已确认它属于这条分配，核清后可以不再重查
        _update_billing(call_id, allocation_id=effective_alloc)
        call = db.get_conn().execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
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
                "allocation_id": call["allocation_id"],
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
                     "generation": row["generation"], "target_seconds": BLOCK,
                     "allocation_id": row["allocation_id"]},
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


@app.post("/calls/{call_id}/allocation")
def pin_call_allocation(call_id: str, req: dict) -> dict:
    """核清专用：为在途呼叫补录它固定的分配（不接通、不改路由、不改已发生费用）。

    只接受仍未结束（PENDING/CONNECTED）且尚未固化的呼叫；已接通并已账务的
    呼叫不允许换账户——那会改写已发生的扣费归属。
    """
    allocation_id = (req or {}).get("allocation_id")
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = conn.execute(
            "SELECT * FROM calls WHERE call_id=?", (call_id,)
        ).fetchone()
        if row is None:
            conn.rollback()
            raise HTTPException(404, "call not found")
        if row["status"] not in ("PENDING", "CONNECTED"):
            conn.rollback()
            raise HTTPException(409, f"call already terminal: {row['status']}")
        if row["billing_status"] in ("BILLED",):
            conn.rollback()
            raise HTTPException(
                409, "call is already billed; its allocation cannot be rewritten"
            )
        if row["allocation_frozen"]:
            conn.rollback()
            raise HTTPException(
                409, "call allocation is frozen at selection; it is never re-resolved"
            )
        conn.execute(
            "UPDATE calls SET allocation_id=? WHERE call_id=?",
            (allocation_id, call_id),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return _call_brief(db.get_conn().execute(
        "SELECT * FROM calls WHERE call_id=?", (call_id,)
    ).fetchone())


# ---------------------------------------------------------------- 号码回收 / 再发放（交换机侧）

@app.post("/internal/allocations/mirror")
def mirror_allocation(req: AllocationMirrorReq) -> dict:
    """只登记号码的当前分配（供选择时固化），不落闸也不抬闸。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        conn.execute(
            "INSERT INTO number_allocations(number,allocation_id,bound_at,operation_id)"
            " VALUES(?,?,?,NULL) ON CONFLICT(number) DO UPDATE SET"
            " allocation_id=excluded.allocation_id, bound_at=excluded.bound_at",
            (req.number, req.allocation_id, _now()),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {"number": req.number, "allocation_id": req.allocation_id}


@app.post("/internal/allocations")
def bind_allocation(req: AllocationBindReq) -> dict:
    """登记号码的账务分配；hold=True 落闸（停用生效），hold=False 到点抬闸（再发放）。

    - 落闸只影响这个号码：其他号码的选择/接通完全不受影响；
    - 抬闸时把路由与分配镜像一起指向新一代，并记录新一代从哪一秒起可用；
    - 闸门落下期间已在途的呼叫不受影响（它们已固化自己的 allocation_id）。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        now_sec = _clock_now(conn)
        if req.hold:
            same = conn.execute(
                "SELECT * FROM number_holds WHERE operation_id=? AND number=?",
                (req.operation_id, req.number),
            ).fetchone()
            if same is not None:
                conn.rollback()
                if (same["allocation_id"] != req.allocation_id
                        or same["effective_clock"] != req.effective_at_clock
                        or same["quarantine_seconds"] != req.quarantine_seconds):
                    raise HTTPException(
                        409,
                        {"error": "operation_id_conflict",
                         "operation_id": req.operation_id},
                    )
                return _hold_view(conn, same, now_sec) | {"idempotent": True}
            route = conn.execute(
                "SELECT generation FROM routes WHERE number=?", (req.number,)
            ).fetchone()
            if route is None:
                conn.rollback()
                raise HTTPException(404, f"number {req.number} not routed")
            if req.quarantine_seconds <= 0:
                conn.rollback()
                raise HTTPException(422, "hold requires a positive quarantine_seconds")
            existing = conn.execute(
                "SELECT * FROM number_holds WHERE number=? AND state='ACTIVE'"
                " AND effective_clock<=?",
                (req.number, now_sec),
            ).fetchone()
            if existing is not None:
                conn.rollback()
                raise HTTPException(
                    409,
                    {
                        "error": "number_hold_already_active",
                        "number": req.number,
                        "operation_id": existing["operation_id"],
                        "effective_clock": existing["effective_clock"],
                    },
                )
            reissue_at = req.effective_at_clock + req.quarantine_seconds
            alloc = conn.execute(
                "SELECT allocation_id FROM number_allocations WHERE number=?",
                (req.number,),
            ).fetchone()
            if alloc is None:
                conn.execute(
                    "INSERT INTO number_allocations(number,allocation_id,bound_at,operation_id)"
                    " VALUES(?,?,?,?)",
                    (req.number, req.allocation_id, _now(), req.operation_id),
                )
            elif alloc["allocation_id"] != req.allocation_id:
                # 旧客户当前用的分配与交换机镜像不一致：以本次登记的当期分配为准
                conn.execute(
                    "UPDATE number_allocations SET allocation_id=?, bound_at=?,"
                    " operation_id=? WHERE number=?",
                    (req.allocation_id, _now(), req.operation_id, req.number),
                )
            conn.execute(
                "INSERT INTO number_holds(operation_id,number,allocation_id,state,"
                " effective_clock,quarantine_seconds,reissue_at_clock,created_at)"
                " VALUES(?,?,?, 'ACTIVE', ?,?,?,?)",
                (req.operation_id, req.number, req.allocation_id,
                 req.effective_at_clock, req.quarantine_seconds, reissue_at, _now()),
            )
            # 停用生效前已选路、尚在排队/未首次申请的呼叫：它们属于旧分配。
            # 选择早于闸门落下，给它们补记旧分配并冻结，之后号码再发放也不改道。
            conn.execute(
                "UPDATE calls SET allocation_id=?, allocation_frozen=1"
                " WHERE number=? AND status IN ('PENDING','CONNECTED')"
                " AND allocation_id IS NULL",
                (req.allocation_id, req.number),
            )
            conn.commit()
            return {
                "operation_id": req.operation_id,
                "number": req.number,
                "hold": "ACTIVE",
                "allocation_id": req.allocation_id,
                "effective_clock": req.effective_at_clock,
                "clock_now": now_sec,
                "quarantine_seconds": req.quarantine_seconds,
                "reissue_at_clock": reissue_at,
                "number_in_service": now_sec < req.effective_at_clock,
            }

        # hold=False：再发放（或重复发送同一次再发放）
        existing = conn.execute(
            "SELECT * FROM number_holds WHERE operation_id=?", (req.operation_id,)
        ).fetchone()
        if existing is not None:
            conn.rollback()
            if existing["new_allocation_id"] != req.allocation_id:
                raise HTTPException(
                    409,
                    {
                        "error": "operation_id_conflict",
                        "operation_id": req.operation_id,
                        "note": "same reissue operation with a different allocation_id",
                    },
                )
            return _hold_view(conn, existing, now_sec) | {"idempotent": True}
        previous = conn.execute(
            "SELECT * FROM number_holds WHERE reissue_operation_id=?"
            " AND state='RELEASED' LIMIT 1",
            (req.operation_id,),
        ).fetchone()
        if previous is not None:
            # 同一次再发放的重送：闸门已经抬起，返回原事实，不重复抬闸
            conn.rollback()
            return _hold_view(conn, previous, now_sec) | {"idempotent": True}
        quiesce = conn.execute(
            "SELECT * FROM number_holds WHERE number=? AND state='ACTIVE'"
            " AND new_allocation_id IS NULL",
            (req.number,),
        ).fetchone()
        if quiesce is None:
            conn.rollback()
            raise HTTPException(
                409,
                {"error": "no_active_hold", "number": req.number},
            )
        if req.effective_at_clock < quiesce["effective_clock"]:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "reissue_before_deactivation",
                    "effective_clock": quiesce["effective_clock"],
                },
            )
        conn.execute(
            "UPDATE number_holds SET new_allocation_id=?, reissue_operation_id=?,"
            " reissue_at_clock=? WHERE operation_id=? AND state='ACTIVE'",
            (req.allocation_id, req.operation_id, req.effective_at_clock,
             quiesce["operation_id"]),
        )
        if req.effective_at_clock <= now_sec:
            _auto_apply_releases(conn)
        row = conn.execute(
            "SELECT * FROM number_holds WHERE operation_id=?",
            (quiesce["operation_id"],),
        ).fetchone()
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return _hold_view(conn, row, now_sec)


def _hold_view(conn, hold, now_sec: int) -> dict:
    return {
        "operation_id": hold["operation_id"],
        "reissue_operation_id": hold["reissue_operation_id"],
        "number": hold["number"],
        "hold": hold["state"],
        "allocation_id": hold["allocation_id"],
        "effective_clock": hold["effective_clock"],
        "quarantine_seconds": hold["quarantine_seconds"],
        "reissue_at_clock": hold["reissue_at_clock"],
        "new_allocation_id": hold["new_allocation_id"],
        "generation": hold["generation"] if "generation" in hold.keys() else None,
        "released_clock": hold["released_clock"],
        "clock_now": now_sec,
        "number_in_service": hold["state"] == "RELEASED",
    }


@app.post("/internal/allocations/{number}/activate")
def activate_allocation(number: str) -> dict:
    """把已到点的再发放立即结算（幂等）：抬起闸门、路由与分配指向新一代。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        released = _auto_apply_releases(conn)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    view = get_allocation(number)
    view["released_holds"] = released
    return view


@app.get("/internal/allocations/{number}")
def get_allocation(number: str) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        _auto_apply_releases(conn)
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    alloc = conn.execute(
        "SELECT * FROM number_allocations WHERE number=?", (number,)
    ).fetchone()
    holds = conn.execute(
        "SELECT * FROM number_holds WHERE number=? ORDER BY created_at",
        (number,),
    ).fetchall()
    now_sec = _clock_now(conn)
    active = conn.execute(
        "SELECT COUNT(*) c FROM number_holds WHERE number=? AND state='ACTIVE'"
        " AND effective_clock<=?",
        (number, now_sec),
    ).fetchone()["c"]
    return {
        "number": number,
        "allocation_id": alloc["allocation_id"] if alloc else None,
        "in_service": active == 0,
        "clock_now": now_sec,
        "holds": [_hold_view(conn, h, now_sec) for h in holds],
    }


@app.post("/internal/allocations/{number}/clock")
def advance_alloc_clock(number: str, req: AllocationClockReq) -> dict:
    """推进模拟时钟并立即结算到点的再发放（演练用，与客服时钟共用）。"""
    to_seconds = req.to_seconds
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        current = _clock_now(conn)
        if to_seconds < current:
            conn.rollback()
            raise HTTPException(
                409, f"clock can only advance; now={current}, requested={to_seconds}"
            )
        conn.execute("UPDATE sim_clock SET now_sec=? WHERE id=1", (to_seconds,))
        released = _auto_apply_releases(conn)
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {"clock_now": to_seconds, "released_holds": released}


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
