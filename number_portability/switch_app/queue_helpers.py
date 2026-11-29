"""客服排队模块与主应用共用的纯数据库辅助函数。

只依赖 db，不导入 main / contact_center，避免循环导入。
调用方必须自己持有（或随后开启）数据库事务。
"""
from . import db


def clock_now(conn) -> int:
    """读取模拟时钟当前秒数。"""
    return conn.execute("SELECT now_sec FROM sim_clock WHERE id=1").fetchone()["now_sec"]


def expire_due_invitations(conn) -> list[str]:
    """把已到截止时刻仍在 RINGING 的邀请置为 EXPIRED，来电回到 QUEUED。

    来电保留原 enqueue_seq（排队顺序不变），且该坐席不会再被邀请接听本来电。
    返回到期的 invitation_id 列表。调用方需持有事务。
    """
    now_sec = clock_now(conn)
    due = conn.execute(
        "SELECT * FROM invitations WHERE state='RINGING' AND expires_clock<=?",
        (now_sec,),
    ).fetchall()
    expired = []
    for inv in due:
        conn.execute(
            "UPDATE invitations SET state='EXPIRED', decided_clock=?, decided_at=?,"
            " note='invitation ttl elapsed without answer' WHERE invitation_id=?",
            (now_sec, _iso_now(), inv["invitation_id"]),
        )
        conn.execute(
            "UPDATE calls SET queue_state='QUEUED' WHERE call_id=?"
            " AND queue_state='RINGING'",
            (inv["call_id"],),
        )
        expired.append(inv["invitation_id"])
    return expired


def release_queue_seat(conn, call_id: str, *, closed: bool = False) -> None:
    """来电终结（接入失败/挂机/停话/核清收口）时释放坐席席位。

    - RINGING 邀请撤销（REVOKED）；
    - ACCEPTED 邀请收口为 COMPLETED：记录保留可查，但不再占席位，
      坐席（仍在线时）从此可以接另一通来电的新邀请；
    - 来电 queue_state 收口为 CLOSED。
    参数 closed 仅为兼容旧调用点保留，当前所有终结路径都按 CLOSED 处理。
    调用方需持有事务。
    """
    call = conn.execute(
        "SELECT queue_endpoint, queue_state FROM calls WHERE call_id=?", (call_id,)
    ).fetchone()
    if call is None or call["queue_endpoint"] is None:
        return
    conn.execute(
        "UPDATE calls SET queue_state='CLOSED' WHERE call_id=?", (call_id,)
    )
    # 仍在响铃的邀请（终结路径通常已先撤销，这里幂等兜底）
    conn.execute(
        "UPDATE invitations SET state='REVOKED', decided_clock=?, decided_at=?,"
        " note=COALESCE(note,'call ended before answer')"
        " WHERE call_id=? AND state='RINGING'",
        (clock_now(conn), _iso_now(), call_id),
    )
    # 已接受邀请随来电终结收口：坐席席位从此可分派给另一通来电（坐席仍在线时）。
    conn.execute(
        "UPDATE invitations SET state='COMPLETED', decided_clock=COALESCE(decided_clock,?),"
        " decided_at=COALESCE(decided_at,?),"
        " note=COALESCE(note,'call ended; seat released')"
        " WHERE call_id=? AND state='ACCEPTED'",
        (clock_now(conn), _iso_now(), call_id),
    )


def invitation_brief(row) -> dict:
    if row is None:
        return None
    return {
        "invitation_id": row["invitation_id"],
        "call_id": row["call_id"],
        "endpoint": row["endpoint"],
        "agent_id": row["agent_id"],
        "state": row["state"],
        "enqueue_seq": row["enqueue_seq"],
        "created_clock": row["created_clock"],
        "expires_clock": row["expires_clock"],
        "decided_clock": row["decided_clock"],
        "decided_at": row["decided_at"],
        "note": row["note"],
    }


def _iso_now() -> str:
    from datetime import datetime, timezone
    return datetime.now(timezone.utc).isoformat()


def ensure_clock_initialized() -> None:
    """启动时确保模拟时钟行存在（init_db 已处理，这里幂等兜底）。"""
    conn = db.get_conn()
    conn.execute("INSERT OR IGNORE INTO sim_clock(id, now_sec) VALUES(1, 0)")
    conn.commit()
