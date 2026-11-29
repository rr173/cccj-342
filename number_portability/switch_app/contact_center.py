"""客服排队与分派（contact center）。

纪律（全部状态落在交换机自己的 SQLite，重启可恢复，只通过 HTTP 演练）：

1. 一个接入点至多登记一个客服队列，登记时指定邀请有效秒数（正整数）。
   来电选择路由时若命中已登记队列的接入点即入队，否则沿用原即时接听方式。
   号码携转后：已选路的来电留在原接入点/原队列，后来选路的来电用新接入点。

2. 坐席可加入多个队列，但全局同一时刻至多处理一个邀请或一通通话：
   - RINGING 邀请持有席位；坐席已接受（ACCEPTED/接通中/待核清/通话中）也持有席位；
   - 席位只在「接入失败 / 正常挂机 / 因余额停话」后释放（坐席仍在线即可接新邀请）。

3. 分派按全局入队先后（enqueue_seq）：给最早存在合适空闲坐席的来电发一个邀请；
   更早的来电暂时没有可用坐席时，可以先处理后面的来电。
   多个坐席可接同一来电时，按坐席 ID 升序选人。

4. 坐席可接受/拒绝本人的邀请。拒绝或到期未答：来电保留原排队顺序（enqueue_seq 不变），
   且不再向该坐席重发本来电的邀请。坐席下线撤销其未接受（RINGING）的邀请；
   已接受的来电继续由该坐席处理，下线坐席不接新邀请。

5. 模拟时钟驱动到期：推进时钟后，已到 expires_clock 的 RINGING 邀请立即 EXPIRED；
   到达截止时刻即不能接受（accept 路径也会即时判到期）。

6. 坐席接受后走原有预付费接通路径（同一 call_id、同一固化路由）：
   - 等待、响铃、未实际接通均不收费；
   - 接通回复丢失 / 账务授权暂不确定：席位保留，绝不能借给另一通来电；
   - 一通来电待核清不阻止其他空闲坐席接听别的来电。

7. 来电方通过原有挂机入口（POST /calls/{id}/hangup）离队；
   迟到或重复的接受/拒绝不能替另一个邀请接通，也不能使已结束的来电恢复。
"""
import uuid
from typing import Optional

from fastapi import APIRouter, HTTPException

from . import db
from .main import ConfirmReq, _call_brief, _confirm_core, _now
from .queue_helpers import (
    clock_now as _clock_now,
    expire_due_invitations as _expire_due_invitations,
    invitation_brief as _invitation_brief,
)
from .schemas import (
    AgentJoinQueueReq,
    AgentOnlineReq,
    ClockAdvanceReq,
    DispatchReq,
    InvitationAcceptReq,
    InvitationRejectReq,
    QueueRegisterReq,
)

router = APIRouter()


# ---------------------------------------------------------------- 队列登记

@router.post("/contact-center/queues")
def register_queue(req: QueueRegisterReq) -> dict:
    """在接入点上登记客服队列。一个接入点至多一个队列，重复登记 409。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT * FROM call_queues WHERE endpoint=?", (req.endpoint,)
        ).fetchone()
        if existing is not None:
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "queue_already_registered",
                    "endpoint": req.endpoint,
                    "invite_ttl_seconds": existing["invite_ttl_sec"],
                },
            )
        conn.execute(
            "INSERT INTO call_queues(endpoint, invite_ttl_sec, created_at) VALUES(?,?,?)",
            (req.endpoint, req.invite_ttl_seconds, _now()),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "endpoint": req.endpoint,
        "invite_ttl_seconds": req.invite_ttl_seconds,
        "registered": True,
    }


@router.get("/contact-center/queues")
def list_queues(endpoint: Optional[str] = None) -> dict:
    conn = db.get_conn()
    if endpoint:
        row = conn.execute(
            "SELECT * FROM call_queues WHERE endpoint=?", (endpoint,)
        ).fetchone()
        if row is None:
            raise HTTPException(404, "no queue registered on this endpoint")
        return {"queue": _queue_view(conn, row)}
    rows = conn.execute(
        "SELECT * FROM call_queues ORDER BY endpoint"
    ).fetchall()
    return {"queues": [_queue_view(conn, r) for r in rows]}


def _queue_view(conn, row) -> dict:
    waiting = conn.execute(
        "SELECT COUNT(*) c FROM calls WHERE queue_endpoint=?"
        " AND queue_state IN ('QUEUED','RINGING') AND status='PENDING'",
        (row["endpoint"],),
    ).fetchone()["c"]
    agents = conn.execute(
        "SELECT a.agent_id, a.status FROM agent_queue_membership m"
        " JOIN agents a ON a.agent_id=m.agent_id WHERE m.endpoint=?"
        " ORDER BY a.agent_id",
        (row["endpoint"],),
    ).fetchall()
    return {
        "endpoint": row["endpoint"],
        "invite_ttl_seconds": row["invite_ttl_sec"],
        "created_at": row["created_at"],
        "waiting_calls": waiting,
        "agents": [dict(r) for r in agents],
    }


# ---------------------------------------------------------------- 坐席上线 / 下线 / 加队列

@router.post("/contact-center/agents/online")
def agent_online(req: AgentOnlineReq) -> dict:
    """坐席上线，可同时加入若干队列。重复上线幂等（保持在线，可补加入队列）。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT * FROM agents WHERE agent_id=?", (req.agent_id,)
        ).fetchone()
        if existing is None:
            conn.execute(
                "INSERT INTO agents(agent_id,status,created_at,online_at)"
                " VALUES(?, 'ONLINE', ?, ?)",
                (req.agent_id, _now(), _now()),
            )
        else:
            conn.execute(
                "UPDATE agents SET status='ONLINE', online_at=COALESCE(online_at,?),"
                " offline_at=NULL WHERE agent_id=?",
                (_now(), req.agent_id),
            )
        joined = []
        for ep in dict.fromkeys(req.queues):
            queue = conn.execute(
                "SELECT 1 FROM call_queues WHERE endpoint=?", (ep,)
            ).fetchone()
            if queue is None:
                conn.rollback()
                raise HTTPException(
                    404, f"cannot join: no queue registered on endpoint {ep}"
                )
            cur = conn.execute(
                "INSERT OR IGNORE INTO agent_queue_membership(agent_id,endpoint,joined_at)"
                " VALUES(?,?,?)",
                (req.agent_id, ep, _now()),
            )
            if cur.rowcount:
                joined.append(ep)
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {"agent_id": req.agent_id, "status": "ONLINE", "joined": joined}


@router.post("/contact-center/agents/{agent_id}/offline")
def agent_offline(agent_id: str) -> dict:
    """坐席下线：撤销其未接受（RINGING）的邀请，来电重新可分派；
    已接受/已接通的来电继续由该坐席处理，下线坐席不接新邀请。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        agent = conn.execute(
            "SELECT * FROM agents WHERE agent_id=?", (agent_id,)
        ).fetchone()
        if agent is None:
            conn.rollback()
            raise HTTPException(404, "agent not found")
        conn.execute(
            "UPDATE agents SET status='OFFLINE', offline_at=? WHERE agent_id=?",
            (_now(), agent_id),
        )
        now_sec = _clock_now(conn)
        revoked = []
        ringing = conn.execute(
            "SELECT * FROM invitations WHERE agent_id=? AND state='RINGING'",
            (agent_id,),
        ).fetchall()
        for inv in ringing:
            conn.execute(
                "UPDATE invitations SET state='REVOKED', decided_clock=?, decided_at=?,"
                " note='agent went offline before answering' WHERE invitation_id=?",
                (now_sec, _now(), inv["invitation_id"]),
            )
            # 来电回到等待，保留原 enqueue_seq
            conn.execute(
                "UPDATE calls SET queue_state='QUEUED' WHERE call_id=?"
                " AND queue_state='RINGING'",
                (inv["call_id"],),
            )
            revoked.append(inv["invitation_id"])
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "agent_id": agent_id,
        "status": "OFFLINE",
        "revoked_invitations": revoked,
        "note": "accepted/connected calls stay with this agent until they end",
    }


@router.post("/contact-center/agents/{agent_id}/queues")
def agent_join_queue(agent_id: str, req: AgentJoinQueueReq) -> dict:
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        agent = conn.execute(
            "SELECT 1 FROM agents WHERE agent_id=?", (agent_id,)
        ).fetchone()
        if agent is None:
            conn.rollback()
            raise HTTPException(404, "agent not found; bring online first")
        queue = conn.execute(
            "SELECT 1 FROM call_queues WHERE endpoint=?", (req.endpoint,)
        ).fetchone()
        if queue is None:
            conn.rollback()
            raise HTTPException(
                404, f"no queue registered on endpoint {req.endpoint}"
            )
        cur = conn.execute(
            "INSERT OR IGNORE INTO agent_queue_membership(agent_id,endpoint,joined_at)"
            " VALUES(?,?,?)",
            (agent_id, req.endpoint, _now()),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "agent_id": agent_id,
        "endpoint": req.endpoint,
        "joined": bool(cur.rowcount),
        "idempotent": not bool(cur.rowcount),
    }


@router.get("/contact-center/agents/{agent_id}")
def get_agent(agent_id: str) -> dict:
    conn = db.get_conn()
    agent = conn.execute(
        "SELECT * FROM agents WHERE agent_id=?", (agent_id,)
    ).fetchone()
    if agent is None:
        raise HTTPException(404, "agent not found")
    queues = [
        r["endpoint"]
        for r in conn.execute(
            "SELECT endpoint FROM agent_queue_membership WHERE agent_id=?"
            " ORDER BY endpoint",
            (agent_id,),
        ).fetchall()
    ]
    # 当前全局席位占用：至多一个未决邀请或一通进行中来电。
    # COMPLETED/REVOKED 等历史邀请不占席位（坐席仍在线即可接新邀请）。
    seat = conn.execute(
        "SELECT * FROM invitations"
        " WHERE agent_id=? AND state IN ('RINGING','ACCEPTED')"
        " ORDER BY created_clock DESC LIMIT 1",
        (agent_id,),
    ).fetchone()
    return {
        "agent_id": agent_id,
        "status": agent["status"],
        "online_at": agent["online_at"],
        "offline_at": agent["offline_at"],
        "queues": queues,
        "seat": _invitation_brief(seat) if seat else None,
        "available": seat is None and agent["status"] == "ONLINE",
    }


@router.get("/contact-center/agents")
def list_agents() -> dict:
    conn = db.get_conn()
    rows = conn.execute("SELECT agent_id, status FROM agents ORDER BY agent_id").fetchall()
    return {"agents": [dict(r) for r in rows]}


# ---------------------------------------------------------------- 触发分派

@router.post("/contact-center/dispatch")
def dispatch(req: DispatchReq) -> dict:
    """按全局入队先后分派：每轮给最早有合适空闲坐席的来电发一个邀请。

    更早的来电若所有坐席都忙/都已拒绝过，就跳过，先处理后面的来电。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        _expire_due_invitations(conn)
        now_sec = _clock_now(conn)
        issued = []
        # 全局入队先后；只考虑仍在等待（QUEUED）且尚未接通的来电
        candidates = conn.execute(
            "SELECT * FROM calls WHERE queue_state='QUEUED' AND status='PENDING'"
            " ORDER BY enqueue_seq, selected_at"
        ).fetchall()
        for call in candidates:
            if len(issued) >= req.max_invitations:
                break
            # 该来电此前拒绝/到期/撤销过的坐席不再收到本来电的邀请
            tried = {
                r["agent_id"]
                for r in conn.execute(
                    "SELECT agent_id FROM invitations WHERE call_id=?"
                    " AND state IN ('REJECTED','EXPIRED','REVOKED')",
                    (call["call_id"],),
                ).fetchall()
            }
            # 全局忙席：持有未决邀请（RINGING）或已接受但尚未收口（ACCEPTED）。
            # REJECTED/EXPIRED/REVOKED/COMPLETED 都是历史，不占席位。
            busy = {
                r["agent_id"]
                for r in conn.execute(
                    "SELECT DISTINCT agent_id FROM invitations"
                    " WHERE state IN ('RINGING','ACCEPTED')"
                ).fetchall()
            }
            # 合适坐席：在线、加入了这个队列、未试过且当前全局空闲；按 agent_id 升序
            chosen_row = conn.execute(
                "SELECT a.agent_id FROM agents a"
                " JOIN agent_queue_membership m ON m.agent_id=a.agent_id"
                " WHERE a.status='ONLINE' AND m.endpoint=?"
                " ORDER BY a.agent_id",
                (call["queue_endpoint"],),
            ).fetchall()
            chosen = next(
                (r["agent_id"] for r in chosen_row
                 if r["agent_id"] not in tried and r["agent_id"] not in busy),
                None,
            )
            if chosen is None:
                continue  # 最早来电暂无可用坐席：跳过，继续看下一通

            queue = conn.execute(
                "SELECT * FROM call_queues WHERE endpoint=?", (call["queue_endpoint"],)
            ).fetchone()
            invitation_id = "inv-" + uuid.uuid4().hex
            conn.execute(
                "INSERT INTO invitations(invitation_id,call_id,endpoint,agent_id,state,"
                "enqueue_seq,created_clock,expires_clock) VALUES(?,?,?,?, 'RINGING',?,?,?)",
                (
                    invitation_id,
                    call["call_id"],
                    call["queue_endpoint"],
                    chosen,
                    call["enqueue_seq"],
                    now_sec,
                    now_sec + queue["invite_ttl_sec"],
                ),
            )
            conn.execute(
                "UPDATE calls SET queue_state='RINGING' WHERE call_id=?",
                (call["call_id"],),
            )
            issued.append(
                {
                    "invitation_id": invitation_id,
                    "call_id": call["call_id"],
                    "endpoint": call["queue_endpoint"],
                    "agent_id": chosen,
                    "enqueue_seq": call["enqueue_seq"],
                    "created_clock": now_sec,
                    "expires_clock": now_sec + queue["invite_ttl_sec"],
                    "state": "RINGING",
                }
            )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "issued": issued,
        "count": len(issued),
        "clock_now": _clock_now(db.get_conn()),
    }


# ---------------------------------------------------------------- 邀请：接受 / 拒绝 / 查询

@router.post("/contact-center/invitations/{invitation_id}/accept")
def accept_invitation(invitation_id: str, req: Optional[InvitationAcceptReq] = None) -> dict:
    """坐席接受本人的邀请：复用原预付费接通路径（同 call_id、同固化路由）。

    - 非本人/不存在 -> 404；RINGING 之外的邀请（已拒绝/到期/撤销/已接受）-> 409；
    - 到达截止时刻 -> 409，邀请即时置 EXPIRED，来电保留排队顺序；
    - 接受成功后即使接通结果未知（回复丢失/授权暂不确定），席位也不借给另一通来电。
    """
    req = req or InvitationAcceptReq()
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        _expire_due_invitations(conn)
        inv = conn.execute(
            "SELECT * FROM invitations WHERE invitation_id=?", (invitation_id,)
        ).fetchone()
        if inv is None:
            conn.rollback()
            raise HTTPException(404, "invitation not found")
        call = conn.execute(
            "SELECT * FROM calls WHERE call_id=?", (inv["call_id"],)
        ).fetchone()
        if inv["state"] == "ACCEPTED":
            # 幂等重试：上次接受后接通结果未知（回复丢失/授权暂不确定），
            # 同一邀请、同一 call_id 再走一次原接通路径（账务按 call_id 幂等）。
            if call["status"] == "CONNECTED":
                conn.rollback()
                return {
                    "invitation": _invitation_brief(inv),
                    "call": _call_brief(call),
                    "idempotent": True,
                }
            if call["status"] != "PENDING":
                conn.rollback()
                raise HTTPException(
                    409,
                    {
                        "error": "call_already_terminal",
                        "invitation_id": invitation_id,
                        "call_status": call["status"],
                        "note": "late accept cannot connect this or another call",
                    },
                )
            conn.commit()
            idempotent = True
        elif inv["state"] != "RINGING":
            # 已到期/拒绝/撤销/收口：迟到接受不能替该邀请或另一邀请接通
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "invitation_expired" if inv["state"] == "EXPIRED"
                    else "invitation_not_pending",
                    "invitation_id": invitation_id,
                    "state": inv["state"],
                    "note": "late or duplicate accept cannot connect this or another call",
                },
            )
        else:
            # 到达截止时刻即不能接受（即使没有显式推进过时钟）
            if _clock_now(conn) >= inv["expires_clock"]:
                conn.execute(
                    "UPDATE invitations SET state='EXPIRED', decided_clock=?,"
                    " decided_at=?, note='expired at accept time' WHERE invitation_id=?",
                    (_clock_now(conn), _now(), invitation_id),
                )
                conn.execute(
                    "UPDATE calls SET queue_state='QUEUED' WHERE call_id=?"
                    " AND queue_state='RINGING'",
                    (inv["call_id"],),
                )
                conn.commit()
                raise HTTPException(
                    409,
                    {
                        "error": "invitation_expired",
                        "invitation_id": invitation_id,
                        "expires_clock": inv["expires_clock"],
                        "clock_now": _clock_now(conn),
                    },
                )
            # 接受先落盘：席位此刻起归该坐席，无论之后接通回复是否丢失都不释放
            conn.execute(
                "UPDATE invitations SET state='ACCEPTED', decided_clock=?,"
                " decided_at=?, note='accepted; billing connection in progress'"
                " WHERE invitation_id=?",
                (_clock_now(conn), _now(), invitation_id),
            )
            conn.execute(
                "UPDATE calls SET queue_state='ACCEPTED' WHERE call_id=?",
                (inv["call_id"],),
            )
            conn.commit()
            idempotent = False
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise

    # 事务外走原有预付费接通（含真实账务 HTTP）。失败/未知均不释放席位：
    # 呼叫保持 PENDING、邀请保持 ACCEPTED，可对同一邀请/call_id 幂等重试核清。
    confirm_req = ConfirmReq(
        accept=True,
        reason=f"agent {inv['agent_id']} accepted invitation {invitation_id}",
        drop_billing_reply=req.drop_billing_reply,
        simulate_lost_authorize_reply=req.simulate_lost_authorize_reply,
    )
    try:
        result = _confirm_core(inv["call_id"], confirm_req, via_agent=True)
    except HTTPException as exc:
        # 503/504 等「结果未知」：席位保留，调用方可查询后用同一邀请重试
        inner = exc.detail if isinstance(exc.detail, dict) else {"detail": exc.detail}
        raise HTTPException(
            exc.status_code,
            {
                **inner,
                "invitation_id": invitation_id,
                "seat_held": True,
                "invitation_state": "ACCEPTED",
                "note": "outcome unknown; seat stays with this agent; retry the same invitation",
            },
        ) from exc
    if idempotent:
        result["idempotent"] = True
    return {
        "invitation": _invitation_brief(
            db.get_conn().execute(
                "SELECT * FROM invitations WHERE invitation_id=?", (invitation_id,)
            ).fetchone()
        ),
        "call": result,
    }


@router.post("/contact-center/invitations/{invitation_id}/reject")
def reject_invitation(invitation_id: str, req: Optional[InvitationRejectReq] = None) -> dict:
    """坐席拒绝本人的邀请：来电保留原排队顺序，且不再向该坐席发本来电的邀请。"""
    req = req or InvitationRejectReq()
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        _expire_due_invitations(conn)
        inv = conn.execute(
            "SELECT * FROM invitations WHERE invitation_id=?", (invitation_id,)
        ).fetchone()
        if inv is None:
            conn.rollback()
            raise HTTPException(404, "invitation not found")
        if inv["state"] != "RINGING":
            conn.rollback()
            raise HTTPException(
                409,
                {
                    "error": "invitation_not_pending",
                    "invitation_id": invitation_id,
                    "state": inv["state"],
                },
            )
        conn.execute(
            "UPDATE invitations SET state='REJECTED', decided_clock=?, decided_at=?,"
            " note=? WHERE invitation_id=?",
            (_clock_now(conn), _now(), req.reason or "agent rejected", invitation_id),
        )
        conn.execute(
            "UPDATE calls SET queue_state='QUEUED' WHERE call_id=?"
            " AND queue_state='RINGING'",
            (inv["call_id"],),
        )
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    row = db.get_conn().execute(
        "SELECT * FROM invitations WHERE invitation_id=?", (invitation_id,)
    ).fetchone()
    call = db.get_conn().execute(
        "SELECT call_id, queue_state, enqueue_seq FROM calls WHERE call_id=?",
        (inv["call_id"],),
    ).fetchone()
    return {
        "invitation": _invitation_brief(row),
        "call": dict(call),
        "note": "call keeps its original queue position; agent will not be re-invited",
    }


@router.get("/contact-center/invitations")
def list_invitations(state: Optional[str] = None, agent_id: Optional[str] = None,
                     call_id: Optional[str] = None) -> dict:
    sql = "SELECT * FROM invitations WHERE 1=1"
    params: list = []
    if state:
        sql += " AND state=?"
        params.append(state.upper())
    if agent_id:
        sql += " AND agent_id=?"
        params.append(agent_id)
    if call_id:
        sql += " AND call_id=?"
        params.append(call_id)
    sql += " ORDER BY created_clock, invitation_id"
    rows = db.get_conn().execute(sql, params).fetchall()
    return {"invitations": [_invitation_brief(r) for r in rows]}


@router.get("/contact-center/invitations/{invitation_id}")
def get_invitation(invitation_id: str) -> dict:
    row = db.get_conn().execute(
        "SELECT * FROM invitations WHERE invitation_id=?", (invitation_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, "invitation not found")
    return _invitation_brief(row)


# ---------------------------------------------------------------- 模拟时钟

@router.post("/contact-center/clock/advance")
def advance_clock(req: ClockAdvanceReq) -> dict:
    """推进模拟时钟（秒，单调不减），并立即把到期的 RINGING 邀请置为 EXPIRED。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        current = _clock_now(conn)
        if req.to_seconds < current:
            conn.rollback()
            raise HTTPException(
                409, f"clock can only advance; now={current}, requested={req.to_seconds}"
            )
        if req.to_seconds > current:
            conn.execute(
                "UPDATE sim_clock SET now_sec=? WHERE id=1", (req.to_seconds,)
            )
        expired = _expire_due_invitations(conn)
        conn.commit()
    except HTTPException:
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "clock_now": req.to_seconds,
        "advanced": req.to_seconds - current,
        "expired_invitations": expired,
    }


@router.get("/contact-center/clock")
def get_clock() -> dict:
    return {"clock_now": _clock_now(db.get_conn())}


# ---------------------------------------------------------------- 排队视图

@router.get("/contact-center/queue-calls")
def list_queue_calls(endpoint: Optional[str] = None,
                     queue_state: Optional[str] = None) -> dict:
    """来电的排队/接听结果（重启后同样可查）。"""
    sql = "SELECT * FROM calls WHERE queue_endpoint IS NOT NULL"
    params: list = []
    if endpoint:
        sql += " AND queue_endpoint=?"
        params.append(endpoint)
    if queue_state:
        sql += " AND queue_state=?"
        params.append(queue_state.upper())
    sql += " ORDER BY enqueue_seq, selected_at"
    rows = db.get_conn().execute(sql, params).fetchall()
    return {"calls": [_queue_call_view(r) for r in rows]}


def _queue_call_view(row) -> dict:
    conn = db.get_conn()
    invs = conn.execute(
        "SELECT * FROM invitations WHERE call_id=? ORDER BY created_clock, invitation_id",
        (row["call_id"],),
    ).fetchall()
    return {
        "call_id": row["call_id"],
        "number": row["number"],
        "endpoint": row["queue_endpoint"],
        "call_status": row["status"],
        "queue_state": row["queue_state"],
        "enqueue_seq": row["enqueue_seq"],
        "selected_at": row["selected_at"],
        "ended_at": row["ended_at"],
        "invitations": [_invitation_brief(i) for i in invs],
    }
