"""账务服务（独立 SQLite、独立 HTTP 服务）。

职责：
- 账户、号码绑定（一个号码只能绑一个账户）、按充值单号幂等充值、运营商每 60 秒单价；
- 通话授权的唯一裁判：第一段能不能付、下一段能不能预付，只在这里判定；
- 共享余额：同一账户所有号码的通话竞争同一笔可用余额，先到先得；
- 接通时冻结「运营商 + 每 60 秒单价」，之后调价或号码携转都不改写这通电话；
- 交换机只能通过 HTTP 请求授权/上报用量/挂机，永远不能直接读写本库。

记账模型（金额、秒数均为整数）：
- 充值总额 recharge_total = Σ recharges.amount；
- 已发生费用 charged_total   = Σ wallet_entries(CHARGE).amount；
- 未核清占用 held            = Σ 未终止通话的 (已授权段数 - 已计费段数) × 冻结单价；
- 可用余额 available         = recharge_total - charged_total - held。

「已授权段数」是账务给交换机的时间支用权，按 60 秒一段。授权出去但尚未
被实际用量核销的部分始终留在 held，不能借给同账户的另一通电话；
通话终止/核清后立即归零，不会长期锁住整户余额。
"""
import uuid
from datetime import datetime, timezone
from typing import Optional

from fastapi import FastAPI, HTTPException

from . import db
from .schemas import (
    AccountOpenReq,
    AllocationEffectiveReq,
    AllocationOpenReq,
    AuthorizeReq,
    BindReq,
    ConnectReq,
    HangupReq,
    PriceReq,
    RechargeReq,
    ReconcileReq,
    UsageReq,
)

app = FastAPI(title="Shared Prepaid Billing Ledger (independent DB)", version="1.0")
BLOCK = 60


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


@app.on_event("startup")
def _startup() -> None:
    db.init_db()


@app.get("/health")
def health() -> dict:
    return {"service": "ledger", "status": "ok"}


# ---------------------------------------------------------------- 内部工具

def _ceil_blocks(seconds: int) -> int:
    return max(0, (max(0, seconds) + BLOCK - 1) // BLOCK)


def _account_totals(conn, account_id: str) -> dict:
    recharged = conn.execute(
        "SELECT COALESCE(SUM(amount),0) v FROM wallet_entries"
        " WHERE account_id=? AND entry_type='RECHARGE'",
        (account_id,),
    ).fetchone()["v"]
    charged = conn.execute(
        "SELECT COALESCE(SUM(amount),0) v FROM wallet_entries"
        " WHERE account_id=? AND entry_type='CHARGE'",
        (account_id,),
    ).fetchone()["v"]
    held = 0
    for r in conn.execute(
        "SELECT authorized_blocks, charged_blocks, price_per_block FROM calls"
        " WHERE account_id=? AND status IN ('AUTHORIZED','ACTIVE')",
        (account_id,),
    ).fetchall():
        held += max(0, r["authorized_blocks"] - r["charged_blocks"]) * r["price_per_block"]
    return {
        "recharge_total": recharged,
        "charged_total": charged,
        "held": held,
        "available": recharged - charged - held,
    }


def _current_price(conn, carrier: str) -> int:
    row = conn.execute(
        "SELECT price FROM carrier_prices WHERE carrier=? ORDER BY seq DESC LIMIT 1",
        (carrier,),
    ).fetchone()
    if row is None:
        raise HTTPException(409, f"carrier {carrier} has no price configured")
    return row["price"]


def _account_row(conn, account_id: str):
    row = conn.execute(
        "SELECT * FROM accounts WHERE account_id=?", (account_id,)
    ).fetchone()
    if row is None:
        raise HTTPException(404, f"account {account_id} not found")
    return row


def _event_once(conn, call_id: str, event: str, key: str, detail: str = "") -> bool:
    """落一条幂等事件；已存在返回 False。调用方必须持有事务。"""
    cur = conn.execute(
        "INSERT OR IGNORE INTO call_events(call_id,event,dedupe_key,detail,at)"
        " VALUES(?,?,?,?,?)",
        (call_id, event, key, detail, _now()),
    )
    return cur.rowcount == 1


def _call_row(conn, call_id: str):
    return conn.execute("SELECT * FROM calls WHERE call_id=?", (call_id,)).fetchone()


def _call_view(row) -> dict:
    return {
        "call_id": row["call_id"],
        "number": row["number"],
        "account_id": row["account_id"],
        "allocation_id": row["allocation_id"] if "allocation_id" in row.keys() else None,
        "carrier": row["carrier"],
        "switch_endpoint": row["switch_endpoint"],
        "generation": row["generation"],
        "price_per_block": row["price_per_block"],
        "status": row["status"],
        "authorized_blocks": row["authorized_blocks"],
        "authorized_seconds": row["authorized_blocks"] * BLOCK,
        "charged_blocks": row["charged_blocks"],
        "charged_seconds_billed": row["charged_blocks"] * BLOCK,
        "charged_amount": row["charged_amount"],
        "last_switch_seconds": row["last_switch_seconds"],
        "stop_reason": row["stop_reason"],
        "anomaly": row["anomaly"],
        "selected_at": row["selected_at"],
        "authorized_at": row["authorized_at"],
        "connected_at": row["connected_at"],
        "ended_at": row["ended_at"],
    }


def _extend_authorization(conn, call, target_seconds: int) -> dict:
    """把授权段数扩到覆盖 target_seconds，仅用当前可用余额，逐段比较-交换。

    返回 {"ok": 是否完全覆盖, "authorized_seconds", "stop", "available"}。
    没有任何扣费发生 —— 扣费只由实际用量产生。
    """
    needed = max(1, _ceil_blocks(target_seconds))
    while call["authorized_blocks"] < needed:
        totals = _account_totals(conn, call["account_id"])
        if totals["available"] < call["price_per_block"]:
            break
        new_blocks = call["authorized_blocks"] + 1
        conn.execute(
            "UPDATE calls SET authorized_blocks=?, updated_at=? WHERE call_id=?",
            (new_blocks, _now(), call["call_id"]),
        )
        _event_once(
            conn, call["call_id"], "AUTHORIZE", f"block-{new_blocks}",
            f"authorized block {new_blocks} at price {call['price_per_block']}",
        )
        call = _call_row(conn, call["call_id"])
    ok = call["authorized_blocks"] >= needed
    return {
        "ok": ok,
        "authorized_blocks": call["authorized_blocks"],
        "authorized_seconds": call["authorized_blocks"] * BLOCK,
        "stop": not ok,
        "available": _account_totals(conn, call["account_id"])["available"],
    }


def _bill_up_to(conn, call, switch_seconds: int) -> dict:
    """按真实累计秒数结算新增段；只增不减，重复/较小秒数不重复扣费。

    超过已授权段的部分不会被计费（也绝不先行发生），只登记 anomaly。
    """
    capped = min(_ceil_blocks(switch_seconds), call["authorized_blocks"])
    new_blocks = max(0, capped - call["charged_blocks"])
    amount = new_blocks * call["price_per_block"]
    if amount:
        conn.execute(
            "INSERT INTO wallet_entries(account_id,entry_type,amount,call_id,carrier,"
            "note,at) VALUES(?, 'CHARGE', ?,?,?,?,?)",
            (
                call["account_id"],
                amount,
                call["call_id"],
                call["carrier"],
                f"blocks {call['charged_blocks']}->{capped} for switch_seconds={switch_seconds}",
                _now(),
            ),
        )
    over = _ceil_blocks(switch_seconds) > call["authorized_blocks"]
    conn.execute(
        "UPDATE calls SET charged_blocks=?, charged_amount=charged_amount+?,"
        " last_switch_seconds=MAX(last_switch_seconds, ?),"
        " anomaly=CASE WHEN ? THEN 'SWITCH_EXCEEDED_AUTHORIZATION' ELSE anomaly END,"
        " updated_at=? WHERE call_id=?",
        (
            max(call["charged_blocks"], capped),
            amount,
            switch_seconds,
            1 if over else 0,
            _now(),
            call["call_id"],
        ),
    )
    return {"new_blocks": new_blocks, "new_amount": amount, "over_authorized": over}


def _mark_connected_and_charge_first(conn, call) -> None:
    """接通：状态转 ACTIVE，并立即产生第一段费用（不足一段也按一段）。"""
    if call["connected_at"] is None:
        conn.execute(
            "UPDATE calls SET status='ACTIVE', connected_at=?, updated_at=?"
            " WHERE call_id=?",
            (_now(), _now(), call["call_id"]),
        )
        call = _call_row(conn, call["call_id"])
    if call["charged_blocks"] == 0:
        # 第一段已在授权时校验过资金，这里落实际费用
        conn.execute(
            "INSERT INTO wallet_entries(account_id,entry_type,amount,call_id,carrier,"
            "note,at) VALUES(?, 'CHARGE', ?,?,?,?,?)",
            (
                call["account_id"],
                call["price_per_block"],
                call["call_id"],
                call["carrier"],
                "first block on connect",
                _now(),
            ),
        )
        conn.execute(
            "UPDATE calls SET charged_blocks=1, charged_amount=charged_amount+?,"
            " updated_at=? WHERE call_id=?",
            (call["price_per_block"], _now(), call["call_id"]),
        )


def _end_call(conn, call_id: str, stop_reason: Optional[str]) -> None:
    conn.execute(
        "UPDATE calls SET status='ENDED', ended_at=?,"
        " stop_reason=COALESCE(stop_reason, ?), updated_at=? WHERE call_id=?",
        (stop_reason, _now(), _now(), call_id),
    )


# ---------------------------------------------------------------- 账户 / 绑定

@app.post("/accounts")
def open_account(req: AccountOpenReq) -> dict:
    account_id = req.account_id or "acct-" + uuid.uuid4().hex
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT * FROM accounts WHERE account_id=?", (account_id,)
        ).fetchone()
        if existing is not None:
            conn.rollback()
            return {"account_id": account_id, "status": existing["status"], "created": False}
        conn.execute(
            "INSERT INTO accounts(account_id,status,created_at) VALUES(?, 'OPEN', ?)",
            (account_id, _now()),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {"account_id": account_id, "status": "OPEN", "created": True}


@app.post("/accounts/{account_id}/enable")
def enable_account(account_id: str) -> dict:
    """启用账户：此后新接通的、绑定到本账户的呼叫才纳入计费。幂等。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _account_row(conn, account_id)
        if row["status"] == "ENABLED":
            conn.rollback()
            return {"account_id": account_id, "status": "ENABLED", "idempotent": True}
        conn.execute(
            "UPDATE accounts SET status='ENABLED', enabled_at=? WHERE account_id=?",
            (_now(), account_id),
        )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {"account_id": account_id, "status": "ENABLED", "idempotent": False}


@app.post("/subscribers/bind")
def bind_number(req: BindReq) -> dict:
    """绑定号码：一个号码只能绑一个账户。同账户重复绑定幂等，换账户 409。

    绑定写的是**当前分配**：有分配台账时只改当期分配（历史分配保留给在途通话）；
    没有台账（既有数据）时退回旧的 subscriptions 语义。号码重新发放时由
    /allocations 直接开启新一代分配，不走这里。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        _account_row(conn, req.account_id)
        existing = conn.execute(
            "SELECT * FROM subscriptions WHERE number=?", (req.number,)
        ).fetchone()
        current, _ = _resolve_allocation(conn, req.number)
        if current is not None:
            if current["account_id"] is not None:
                conn.rollback()
                if current["account_id"] == req.account_id:
                    return {
                        "number": req.number,
                        "account_id": req.account_id,
                        "allocation_id": current["allocation_id"],
                        "bound": False,
                        "idempotent": True,
                    }
                raise HTTPException(
                    409,
                    f"number {req.number} already bound to account"
                    f" {current['account_id']}",
                )
            conn.execute(
                "UPDATE number_allocations SET account_id=? WHERE allocation_id=?",
                (req.account_id, current["allocation_id"]),
            )
            _upsert_subscription(conn, req.number, req.account_id)
            conn.commit()
            return {
                "number": req.number,
                "account_id": req.account_id,
                "allocation_id": current["allocation_id"],
                "bound": True,
            }
        if existing is not None:
            conn.rollback()
            if existing["account_id"] == req.account_id:
                return {
                    "number": req.number,
                    "account_id": req.account_id,
                    "bound": False,
                    "idempotent": True,
                }
            raise HTTPException(
                409,
                f"number {req.number} already bound to account {existing['account_id']}",
            )
        conn.execute(
            "INSERT INTO subscriptions(number,account_id,bound_at) VALUES(?,?,?)",
            (req.number, req.account_id, _now()),
        )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {"number": req.number, "account_id": req.account_id, "bound": True}


@app.post("/subscribers/recharge")
def recharge(req: RechargeReq) -> dict:
    """按充值单号幂等充值；同单号重复提交绝不重复加钱。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = conn.execute(
            "SELECT * FROM recharges WHERE recharge_id=?", (req.recharge_id,)
        ).fetchone()
        if existing is not None:
            conn.rollback()
            if existing["account_id"] != req.account_id or existing["amount"] != req.amount:
                raise HTTPException(
                    409,
                    f"recharge {req.recharge_id} already exists with different payload",
                )
            return {
                "recharge_id": req.recharge_id,
                "account_id": req.account_id,
                "amount": req.amount,
                "idempotent": True,
            }
        _account_row(conn, req.account_id)
        conn.execute(
            "INSERT INTO recharges(recharge_id,account_id,amount,created_at)"
            " VALUES(?,?,?,?)",
            (req.recharge_id, req.account_id, req.amount, _now()),
        )
        conn.execute(
            "INSERT INTO wallet_entries(account_id,entry_type,amount,recharge_id,"
            "note,at) VALUES(?, 'RECHARGE', ?,?,?,?)",
            (req.account_id, req.amount, req.recharge_id, "recharge", _now()),
        )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "recharge_id": req.recharge_id,
        "account_id": req.account_id,
        "amount": req.amount,
        "idempotent": False,
    }


# ---------------------------------------------------------------- 运营商单价

@app.post("/carriers/price")
def set_price(req: PriceReq) -> dict:
    """设置运营商每 60 秒单价（正整数）；只影响之后接通的呼叫。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        seq = conn.execute(
            "SELECT COALESCE(MAX(seq),0)+1 s FROM carrier_prices WHERE carrier=?",
            (req.carrier,),
        ).fetchone()["s"]
        conn.execute(
            "INSERT INTO carrier_prices(carrier,price,seq,effective_at) VALUES(?,?,?,?)",
            (req.carrier, req.price_per_block, seq, _now()),
        )
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    return {
        "carrier": req.carrier,
        "price_per_block": req.price_per_block,
        "seq": seq,
        "effective_at": _now(),
    }


@app.get("/carriers/prices")
def list_prices() -> dict:
    conn = db.get_conn()
    rows = conn.execute(
        "SELECT carrier, price, seq, effective_at FROM carrier_prices"
        " ORDER BY carrier, seq"
    ).fetchall()
    current: dict = {}
    for r in rows:
        current[r["carrier"]] = r["price"]
    return {"current": current, "history": [dict(r) for r in rows]}


# ---------------------------------------------------------------- 号码分配（回收 / 再发放）

def _allocation_row(conn, allocation_id: str):
    return conn.execute(
        "SELECT * FROM number_allocations WHERE allocation_id=?", (allocation_id,)
    ).fetchone()


def _allocation_view(row) -> dict:
    return {
        "allocation_id": row["allocation_id"],
        "number": row["number"],
        "account_id": row["account_id"],
        "effective_clock": row["effective_clock"],
        "status": row["status"],
        "opened_operation_id": row["opened_operation_id"],
        "superseded_operation_id": row["superseded_operation_id"],
        "superseded_at": row["superseded_at"],
        "label": row["label"],
    }


def _resolve_allocation(conn, number: str, at_clock: Optional[int] = None):
    """解析号码在 at_clock（缺省为交换机模拟时钟当前秒）时应使用的分配。

    只取 effective_clock <= 该秒的最近一期；读取交换机时钟失败时退化为
    clock=0，此时只会命中「显式立即生效（effective_clock<=0）」的分配，
    绝不会凭猜测把号码判给尚未生效的新账户。返回 (row | None, clock_known)。
    """
    if at_clock is None:
        from . import clock as _clock_mod
        at_clock, clock_known = _clock_mod.ledger_clock_now()
    else:
        clock_known = True
    row = conn.execute(
        "SELECT * FROM number_allocations WHERE number=? AND effective_clock<=?"
        " ORDER BY effective_clock DESC, created_at DESC LIMIT 1",
        (number, at_clock),
    ).fetchone()
    return row, clock_known


@app.post("/allocations")
def open_allocation(req: AllocationOpenReq) -> dict:
    """开启/接管一条号码分配。重送同一分配号必须参数一致（否则 409）。

    - account_id 为空 = 这一期分配从没有过账户（旧客户从未绑定）；
    - 同一号码先分配后补绑账户可用 /subscribers/bind，绑定只写当期的分配；
    - 号码有在途电话不影响这里：在途电话按自己固化/选择的分配继续办理。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = _allocation_row(conn, req.allocation_id)
        if existing is not None:
            same = (
                existing["number"] == req.number
                and existing["account_id"] == req.account_id
                and existing["effective_clock"] == req.effective_at_clock
            )
            conn.rollback()
            if not same:
                raise HTTPException(
                    409,
                    {
                        "error": "allocation_id_conflict",
                        "allocation_id": req.allocation_id,
                        "existing": _allocation_view(existing),
                    },
                )
            return _allocation_view(existing) | {"idempotent": True}

        if req.account_id is not None:
            acct = _account_row(conn, req.account_id)
            if acct["status"] != "ENABLED":
                conn.rollback()
                raise HTTPException(
                    409,
                    {
                        "error": "account_not_enabled",
                        "account_id": req.account_id,
                        "note": "prepaid account must be enabled before it receives a number",
                    },
                )

        # 同一号码里生效时刻不晚于本分配的旧期次，登记为被取代（只作历史，不影响解析）
        conn.execute(
            "UPDATE number_allocations SET status='SUPERSEDED',"
            " superseded_operation_id=COALESCE(superseded_operation_id,?),"
            " superseded_at=COALESCE(superseded_at,?)"
            " WHERE number=? AND allocation_id!=? AND effective_clock<=?",
            (req.operation_id, _now(), req.number, req.allocation_id,
             req.effective_at_clock),
        )
        conn.execute(
            "INSERT INTO number_allocations(allocation_id,number,account_id,"
            "effective_clock,status,opened_operation_id,label,created_at)"
            " VALUES(?,?,?,?, 'OPEN', ?,?,?)",
            (req.allocation_id, req.number, req.account_id,
             req.effective_at_clock, req.operation_id, req.label, _now()),
        )
        if req.account_id is not None:
            _upsert_subscription(conn, req.number, req.account_id)
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return _allocation_view(_allocation_row(conn, req.allocation_id)) | {
        "idempotent": False
    }


@app.post("/allocations/{allocation_id}/effective")
def make_allocation_effective(allocation_id: str, req: AllocationEffectiveReq) -> dict:
    """让一条分配在某模拟秒生效（幂等）：号码的“当前绑定”从此改由它作答。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _allocation_row(conn, allocation_id)
        if row is None:
            conn.rollback()
            raise HTTPException(404, "allocation not found")
        conn.execute(
            "UPDATE number_allocations SET effective_clock=? WHERE allocation_id=?",
            (req.effective_at_clock, allocation_id),
        )
        # effective_clock<=0 视作「已显式生效」：号码的当前绑定改由本分配作答
        if req.effective_at_clock <= 0 and row["account_id"] is not None:
            _upsert_subscription(conn, row["number"], row["account_id"])
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return _allocation_view(_allocation_row(conn, allocation_id))


@app.get("/allocations/{allocation_id}")
def get_allocation(allocation_id: str) -> dict:
    row = _allocation_row(db.get_conn(), allocation_id)
    if row is None:
        raise HTTPException(404, "allocation not found")
    result = _allocation_view(row)
    result["calls"] = [
        _call_view(r)
        for r in db.get_conn().execute(
            "SELECT * FROM calls WHERE allocation_id=? ORDER BY selected_at",
            (allocation_id,),
        ).fetchall()
    ]
    return result


@app.get("/numbers/{number}/allocations")
def list_number_allocations(number: str) -> dict:
    conn = db.get_conn()
    rows = conn.execute(
        "SELECT * FROM number_allocations WHERE number=? ORDER BY effective_clock, created_at",
        (number,),
    ).fetchall()
    current, clock_known = _resolve_allocation(conn, number)
    return {
        "number": number,
        "clock_known": clock_known,
        "current_allocation": _allocation_view(current) if current else None,
        "allocations": [_allocation_view(r) for r in rows],
    }


def _upsert_subscription(conn, number: str, account_id: str) -> None:
    conn.execute(
        "INSERT INTO subscriptions(number,account_id,bound_at) VALUES(?,?,?)"
        " ON CONFLICT(number) DO UPDATE SET account_id=excluded.account_id,"
        " bound_at=excluded.bound_at",
        (number, account_id, _now()),
    )


# ---------------------------------------------------------------- 通话：授权

@app.post("/calls/authorize")
def authorize_call(req: AuthorizeReq) -> dict:
    """接通前授权；也用于交换机推进到下一段前申请扩展授权。

    - 号码未绑定账户 / 账户未启用：不计费（billed=False），照常放行；
    - 已启用账户：第一段必须付得起，否则 402 拒绝，呼叫不得接通；
    - 已有通话重复授权幂等；已结束通话的迟到授权不得复活；
    - 扩展授权只预留资金，不扣费；不足则返回 allowed_seconds=已付段末秒。
    """
    target = req.target_seconds if req.target_seconds and req.target_seconds > 0 else BLOCK
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        existing = _call_row(conn, req.call_id)
        if existing is not None:
            if existing["status"] == "DENIED":
                conn.rollback()
                raise HTTPException(402, existing["stop_reason"] or "call was denied")
            if existing["status"] == "ENDED":
                conn.rollback()
                raise HTTPException(
                    409,
                    {
                        "error": "call_already_ended",
                        "ended": True,
                        "call_id": req.call_id,
                        "note": "late authorization refused; ended call is never resurrected",
                        "call": _call_view(existing),
                    },
                )
            ext = _extend_authorization(conn, existing, target)
            row = _call_row(conn, req.call_id)
            conn.commit()
            return {
                "call_id": req.call_id,
                "account_id": row["account_id"],
                "billed": True,
                "authorized": ext["ok"],
                "authorized_seconds": ext["authorized_seconds"],
                "price_per_block": row["price_per_block"],
                "carrier": row["carrier"],
                "stop": ext["stop"],
                "available_after": ext["available"],
                "idempotent": True,
                "call": _call_view(row),
            }

        # 解析本次通话应使用的分配：
        #   ① 交换机选择时已固化 allocation_id -> 只认它（号码再发放也不改道）；
        #      旧分配从未绑定账户 -> 这通电话按未绑定处理，不因号码后来被发放而改扣新账户。
        #   ② 没有固化（历史数据/号码未受回收管理）-> 解析号码当前生效的分配；
        #      解析不出就不计费，交给交换机按未绑定处理。
        alloc_id = req.allocation_id
        alloc_source = "pinned"
        if alloc_id is not None:
            alloc = _allocation_row(conn, alloc_id)
            if alloc is None:
                conn.rollback()
                raise HTTPException(
                    409,
                    {
                        "error": "unknown_allocation",
                        "allocation_id": alloc_id,
                        "note": "switch pinned an allocation the ledger never opened",
                    },
                )
            if alloc["number"] != req.number:
                conn.rollback()
                raise HTTPException(
                    409,
                    {
                        "error": "allocation_number_mismatch",
                        "allocation_id": alloc_id,
                        "allocation_number": alloc["number"],
                        "call_number": req.number,
                    },
                )
            account_id = alloc["account_id"]
        else:
            alloc_source = "resolved"
            if req.simulate_clock_unavailable:
                alloc, _known = None, False
            else:
                alloc, _known = _resolve_allocation(conn, req.number)
            if alloc is None:
                # 解析不出任何生效分配：按未绑定处理，绝不猜测新账户
                sub = conn.execute(
                    "SELECT account_id FROM subscriptions WHERE number=?",
                    (req.number,),
                ).fetchone()
                account_id = sub["account_id"] if sub else None
            else:
                alloc_id = alloc["allocation_id"]
                account_id = alloc["account_id"]
        if account_id is None:
            conn.commit()
            return {
                "call_id": req.call_id,
                "number": req.number,
                "allocation_id": alloc_id,
                "allocation_source": alloc_source,
                "billed": False,
                "authorized": True,
                "reason": "number not bound to any account; call passes through unbilled",
            }
        acct = _account_row(conn, account_id)
        if acct["status"] != "ENABLED":
            conn.commit()
            return {
                "call_id": req.call_id,
                "number": req.number,
                "account_id": account_id,
                "billed": False,
                "authorized": True,
                "reason": "account not enabled; call passes through unbilled",
            }

        price = _current_price(conn, req.carrier)
        totals = _account_totals(conn, account_id)
        if totals["available"] < price:
            conn.execute(
                "INSERT INTO calls(call_id,number,account_id,allocation_id,carrier,"
                "switch_endpoint,generation,price_per_block,status,stop_reason,"
                "selected_at,updated_at)"
                " VALUES(?,?,?,?,?,?,?,?, 'DENIED', 'insufficient_funds_for_first_block', ?,?)",
                (req.call_id, req.number, account_id, alloc_id, req.carrier,
                 req.switch_endpoint, req.generation, price, _now(), _now()),
            )
            conn.commit()
            raise HTTPException(
                402,
                {
                    "error": "insufficient_funds_for_first_block",
                    "account_id": account_id,
                    "available": totals["available"],
                    "price_per_block": price,
                },
            )

        conn.execute(
            "INSERT INTO calls(call_id,number,account_id,allocation_id,carrier,"
            "switch_endpoint,generation,price_per_block,status,authorized_blocks,"
            "selected_at,authorized_at,updated_at)"
            " VALUES(?,?,?,?,?,?,?,?, 'AUTHORIZED',1,?,?,?)",
            (req.call_id, req.number, account_id, alloc_id, req.carrier,
             req.switch_endpoint, req.generation, price, _now(), _now(), _now()),
        )
        _event_once(conn, req.call_id, "AUTHORIZE", "block-1",
                    f"first block authorized at price {price}")
        row = _call_row(conn, req.call_id)
        ext = _extend_authorization(conn, row, target)
        row = _call_row(conn, req.call_id)
        totals_after = _account_totals(conn, account_id)
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "call_id": req.call_id,
        "account_id": account_id,
        "allocation_id": alloc_id,
        "allocation_source": alloc_source,
        "billed": True,
        "authorized": ext["ok"],
        "authorized_seconds": row["authorized_blocks"] * BLOCK,
        "price_per_block": price,
        "carrier": req.carrier,
        "stop": ext["stop"],
        "available_after": totals_after["available"],
        "held_after": totals_after["held"],
        "idempotent": False,
        "call": _call_view(row),
    }


@app.post("/calls/connect")
def connect_call(req: ConnectReq) -> dict:
    """接通确认：账务侧转 ACTIVE 并立即产生第一段费用。

    重复确认幂等；已结束的通话不得被迟到确认复活。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _call_row(conn, req.call_id)
        if row is None:
            conn.commit()
            return {"call_id": req.call_id, "billed": False, "status": "UNBILLED"}
        if row["status"] == "DENIED":
            conn.rollback()
            raise HTTPException(402, "call was denied for insufficient funds")
        if row["status"] == "ENDED":
            conn.rollback()
            return {
                "call_id": req.call_id,
                "billed": True,
                "status": "ENDED",
                "idempotent": True,
                "note": "call already ended; late connect ignored, no resurrection",
                "call": _call_view(row),
            }
        already = row["status"] == "ACTIVE"
        if not already:
            _mark_connected_and_charge_first(conn, row)
            _event_once(conn, req.call_id, "CONNECT", "first", "connected; first block charged")
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    row = _call_row(conn, req.call_id)
    # 第一段已被实际用量用完、且账户付不起下一段：要求交换机现在停机
    stop = False
    billed_seconds = row["authorized_blocks"] * BLOCK
    if row["status"] == "ACTIVE" and row["charged_blocks"] >= row["authorized_blocks"]:
        if _account_totals(conn, row["account_id"])["available"] < row["price_per_block"]:
            stop = True
    return {
        "call_id": req.call_id,
        "billed": True,
        "status": row["status"],
        "idempotent": already,
        "charged_amount": row["charged_amount"],
        "charged_blocks": row["charged_blocks"],
        "authorized_seconds": billed_seconds,
        "stop": stop,
        "billed_seconds": billed_seconds,
        "call": _call_view(row),
    }


# ---------------------------------------------------------------- 通话：用量

@app.post("/calls/usage")
def usage(req: UsageReq) -> dict:
    """交换机上报真实累计秒数；只对新增段扣费，重复/较小秒数不重复消耗。

    迟到的、在通话结束后的通知只登记，不复活、不再扣费。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _call_row(conn, req.call_id)
        if row is None:
            conn.execute(
                "INSERT INTO usage_reports(call_id,switch_seconds,accepted,note,at)"
                " VALUES(?,?,0,'unknown call',?)",
                (req.call_id, req.switch_seconds, _now()),
            )
            conn.commit()
            raise HTTPException(404, f"call {req.call_id} unknown to ledger")
        if row["status"] == "DENIED":
            conn.execute(
                "INSERT INTO usage_reports(call_id,switch_seconds,accepted,note,at)"
                " VALUES(?,?,0,'denied call',?)",
                (req.call_id, req.switch_seconds, _now()),
            )
            conn.commit()
            raise HTTPException(402, "call was denied")
        if row["status"] == "ENDED":
            conn.execute(
                "INSERT INTO usage_reports(call_id,switch_seconds,accepted,note,at)"
                " VALUES(?,?,0,'late usage after ended; ignored',?)",
                (req.call_id, req.switch_seconds, _now()),
            )
            conn.commit()
            return {
                "call_id": req.call_id,
                "accepted": False,
                "billed": True,
                "status": "ENDED",
                "stop": True,
                "charged_amount": row["charged_amount"],
                "note": "call already ended; late usage ignored, no double charge",
                "call": _call_view(row),
            }

        # 用量到达说明呼叫已发生过；若接通通知丢失也不影响计费
        if row["status"] == "AUTHORIZED":
            _mark_connected_and_charge_first(conn, row)
            _event_once(conn, req.call_id, "CONNECT", "usage-evidence",
                        "connection inferred from usage")
            row = _call_row(conn, req.call_id)

        charge = _bill_up_to(conn, row, req.switch_seconds)
        row = _call_row(conn, req.call_id)
        conn.execute(
            "INSERT INTO usage_reports(call_id,switch_seconds,accepted,note,at)"
            " VALUES(?,?,1,?,?)",
            (req.call_id, req.switch_seconds,
             f"billed {charge['new_blocks']} new block(s)", _now()),
        )
        # 用量已经用满当前授权段：尝试为「下一段」预先取得足额资金（只预留、不扣费）
        stop = False
        reason = None
        if (
            row["status"] == "ACTIVE"
            and row["charged_blocks"] >= row["authorized_blocks"]
        ):
            ext = _extend_authorization(conn, row, (row["authorized_blocks"] + 1) * BLOCK)
            row = _call_row(conn, req.call_id)
            if not ext["ok"]:
                stop = True
                reason = "insufficient_funds_for_next_block"
                conn.execute(
                    "UPDATE calls SET stop_reason=?, updated_at=? WHERE call_id=?",
                    (reason, _now(), req.call_id),
                )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise

    row = _call_row(conn, req.call_id)
    return {
        "call_id": req.call_id,
        "accepted": True,
        "billed": True,
        # stop=True 时交换机必须把已发生秒数截到 billed_seconds 并结束呼叫
        "stop": stop,
        "reason": reason,
        "billed_seconds": row["authorized_blocks"] * BLOCK,
        "charged_blocks": row["charged_blocks"],
        "charged_amount": row["charged_amount"],
        "authorized_seconds": row["authorized_blocks"] * BLOCK,
        "new_charge": charge["new_amount"],
        "over_authorized": charge["over_authorized"],
        "call": _call_view(row),
    }


# ---------------------------------------------------------------- 通话：挂机/核清

@app.post("/calls/hangup")
def hangup(req: HangupReq) -> dict:
    """正常挂机：按交换机已发生的累计秒数结算并终止，终止后 held 归零。

    若交换机没有给出秒数且我方从未收到用量，绝不假定“没发生”：
    通话保持 ACTIVE、授权额度继续占用，等 /calls/{id}/reconcile 核清。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _call_row(conn, req.call_id)
        if row is None:
            conn.rollback()
            raise HTTPException(404, f"call {req.call_id} unknown to ledger")
        if row["status"] == "ENDED":
            conn.rollback()
            return {
                "call_id": req.call_id,
                "billed": True,
                "status": "ENDED",
                "idempotent": True,
                "charged_amount": row["charged_amount"],
                "note": "already ended; duplicate hangup ignored",
                "call": _call_view(row),
            }
        if row["status"] == "DENIED":
            conn.rollback()
            return {"call_id": req.call_id, "billed": False, "status": "DENIED",
                    "idempotent": True}

        if req.switch_seconds is not None:
            if row["status"] == "AUTHORIZED":
                # 挂机代表已接通过：即使接通通知丢失也要补记第一段
                _mark_connected_and_charge_first(conn, row)
                row = _call_row(conn, req.call_id)
            # 按交换机真实累计秒数结算；第一段在接通时已收，这里只补新增段。
            # 即便上报 0 秒，也不会退掉已发生的段费用（接通即一段）。
            _bill_up_to(conn, row, req.switch_seconds)
            _end_call(conn, req.call_id, "hangup")
            note = f"settled at switch_seconds={req.switch_seconds}"
            settled = True
        elif row["last_switch_seconds"] > 0:
            if row["status"] == "AUTHORIZED":
                _mark_connected_and_charge_first(conn, row)
                row = _call_row(conn, req.call_id)
            _bill_up_to(conn, row, row["last_switch_seconds"])
            _end_call(conn, req.call_id, "hangup")
            note = f"settled at last reported switch_seconds={row['last_switch_seconds']}"
            settled = True
        else:
            conn.execute(
                "UPDATE calls SET anomaly='HANGUP_OUTCOME_UNKNOWN', updated_at=?"
                " WHERE call_id=?",
                (_now(), req.call_id),
            )
            note = "outcome unknown: hold retained until reconcile"
            settled = False
        _event_once(
            conn, req.call_id, "HANGUP",
            req.report_id or f"seconds-{req.switch_seconds}",
            note,
        )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise

    row = _call_row(conn, req.call_id)
    totals = _account_totals(conn, row["account_id"])
    return {
        "call_id": req.call_id,
        "billed": True,
        "status": row["status"],
        "settled": settled,
        "charged_amount": row["charged_amount"],
        "charged_blocks": row["charged_blocks"],
        "account_totals": totals,
        "note": note,
        "call": _call_view(row),
    }


@app.post("/calls/cancel")
def cancel_call(call_id: str) -> dict:
    """呼叫未接通（拒接/失败）：撤销授权，不产生费用，释放占用。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _call_row(conn, call_id)
        if row is None:
            conn.commit()
            return {"call_id": call_id, "billed": False, "status": "UNBILLED"}
        if row["status"] in ("ENDED", "DENIED"):
            conn.rollback()
            return {"call_id": call_id, "billed": row["status"] == "ENDED",
                    "status": row["status"], "idempotent": True}
        if row["charged_blocks"] > 0:
            # 已经产生费用意味着实际接通过，不能仅凭这个请求撤销
            conn.rollback()
            raise HTTPException(409, "call already billed; use hangup/reconcile to settle")
        _end_call(conn, call_id, "not_connected")
        _event_once(conn, call_id, "CANCEL", "not-connected", "authorization released")
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {
        "call_id": call_id,
        "billed": True,
        "status": "ENDED",
        "charged_amount": 0,
        "note": "never connected; authorization released, no charge",
    }


@app.post("/calls/{call_id}/reconcile")
def reconcile_call(call_id: str, req: ReconcileReq) -> dict:
    """以交换机权威事实核清“结果未知”的通话，幂等。

    - switch_status=CONNECTED 且给了秒数：结算已知用量，通话继续，占用保留；
    - switch_status=HUNG_UP 且给了秒数：结算到真实秒数并终止，释放剩余占用；
    - switch_status=FAILED：从未接通，撤销授权、不收费。
    已结束通话只返回既成事实，不因迟到事实复活或重复扣费。
    """
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _call_row(conn, call_id)
        if row is None:
            conn.rollback()
            raise HTTPException(404, f"ledger has no record of call {call_id}")
        if row["status"] == "ENDED":
            conn.rollback()
            return {
                "call_id": call_id,
                "billed": True,
                "status": "ENDED",
                "charged_amount": row["charged_amount"],
                "idempotent": True,
                "note": "already ended; authoritative facts kept, no resurrection",
                "call": _call_view(row),
            }
        if row["status"] == "DENIED":
            conn.rollback()
            return {"call_id": call_id, "billed": True, "status": "DENIED",
                    "idempotent": True, "call": _call_view(row)}

        status = (req.switch_status or "").upper()
        if status == "FAILED":
            if row["charged_blocks"] > 0:
                conn.rollback()
                raise HTTPException(409, "switch says FAILED but call was already billed")
            _end_call(conn, call_id, "reconciled_not_connected")
            note = "switch says never connected; authorization released without charge"
        else:
            seconds = req.switch_seconds
            if seconds is None:
                conn.rollback()
                raise HTTPException(422, "reconcile needs switch_seconds for CONNECTED/HUNG_UP")
            if status == "CONNECTED":
                if row["status"] == "AUTHORIZED":
                    _mark_connected_and_charge_first(conn, row)
                    row = _call_row(conn, call_id)
                if seconds > 0:
                    _bill_up_to(conn, row, max(seconds, BLOCK))
                elif row["charged_blocks"] == 0:
                    _mark_connected_and_charge_first(conn, row)
                conn.execute(
                    "UPDATE calls SET anomaly=NULL, updated_at=? WHERE call_id=?",
                    (_now(), call_id),
                )
                note = f"switch CONNECTED at {seconds}s; hold retained for ongoing call"
            else:  # HUNG_UP / ENDED / unknown-but-terminal
                if row["status"] == "AUTHORIZED":
                    _mark_connected_and_charge_first(conn, row)
                    row = _call_row(conn, call_id)
                _bill_up_to(conn, row, max(seconds, BLOCK))
                _end_call(conn, call_id, "reconciled_hangup")
                note = f"reconciled HUNG_UP at switch_seconds={seconds}; ended and hold released"
        _event_once(conn, call_id, "RECONCILE",
                    f"{status}-{req.switch_seconds}", note)
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    row = _call_row(conn, call_id)
    totals = _account_totals(conn, row["account_id"])
    return {
        "call_id": call_id,
        "billed": True,
        "status": row["status"],
        "charged_amount": row["charged_amount"],
        "charged_blocks": row["charged_blocks"],
        "account_totals": totals,
        "note": note,
        "call": _call_view(row),
    }


@app.post("/calls/{call_id}/anomaly")
def mark_anomaly(call_id: str, payload: dict) -> dict:
    """仅登记异常说明，绝不改写金额、归属或状态。"""
    conn = db.get_conn()
    conn.execute("BEGIN IMMEDIATE")
    try:
        row = _call_row(conn, call_id)
        if row is None:
            conn.rollback()
            raise HTTPException(404, f"ledger has no record of call {call_id}")
        note = payload.get("note") or "external anomaly"
        conn.execute(
            "UPDATE calls SET anomaly=?, updated_at=? WHERE call_id=?",
            (note, _now(), call_id),
        )
        conn.commit()
    except HTTPException:
        conn.rollback()
        raise
    except Exception:
        conn.rollback()
        raise
    return {"call_id": call_id, "anomaly": note}


# ---------------------------------------------------------------- 查询

@app.get("/accounts/{account_id}")
def account_detail(account_id: str) -> dict:
    conn = db.get_conn()
    acct = _account_row(conn, account_id)
    totals = _account_totals(conn, account_id)
    numbers = [
        r["number"]
        for r in conn.execute(
            "SELECT number FROM subscriptions WHERE account_id=? ORDER BY number",
            (account_id,),
        ).fetchall()
    ]
    # 当前绑定号码：以「模拟时钟此刻生效的分配」为准。隔离中（已停用未再发放）
    # 或已再发放给别人的号码不再算作本账户的当前绑定；余额/在途/历史费用原样留下。
    from . import clock as _clock_mod
    now_clock, _known = _clock_mod.ledger_clock_now()
    current_numbers, held_by_other_alloc = [], []
    for number in numbers:
        alloc, _known = _resolve_allocation(conn, number, at_clock=now_clock)
        if alloc is not None and alloc["account_id"] != account_id:
            held_by_other_alloc.append(
                {"number": number, "current_allocation": _allocation_view(alloc)}
            )
            continue
        current_numbers.append(number)
    active = conn.execute(
        "SELECT call_id, number, carrier, status, authorized_blocks, charged_blocks,"
        " charged_amount, last_switch_seconds, allocation_id FROM calls"
        " WHERE account_id=? AND status IN ('AUTHORIZED','ACTIVE') ORDER BY selected_at",
        (account_id,),
    ).fetchall()
    return {
        "account_id": account_id,
        "status": acct["status"],
        "numbers": current_numbers,
        "all_bound_numbers": numbers,
        "numbers_bound_elsewhere_now": held_by_other_alloc,
        **totals,
        "active_calls": [dict(r) for r in active],
    }


@app.get("/accounts/{account_id}/calls")
def account_calls(account_id: str) -> dict:
    conn = db.get_conn()
    _account_row(conn, account_id)
    rows = conn.execute(
        "SELECT * FROM calls WHERE account_id=? ORDER BY selected_at", (account_id,)
    ).fetchall()
    return {"account_id": account_id, "calls": [_call_view(r) for r in rows]}


@app.get("/calls/{call_id}")
def get_call(call_id: str) -> dict:
    row = _call_row(db.get_conn(), call_id)
    if row is None:
        raise HTTPException(404, f"ledger has no record of call {call_id}")
    return _call_view(row)


@app.get("/operations/summary")
def operations_summary() -> dict:
    """对账视图：各运营商收入、充值总额、总扣费、当前占用，恒等式可核对。"""
    conn = db.get_conn()
    carriers = [
        dict(r)
        for r in conn.execute(
            "SELECT carrier, COUNT(*) AS billed_calls, SUM(charged_amount) AS revenue,"
            " SUM(charged_blocks) AS billed_blocks FROM calls"
            " WHERE charged_amount > 0 GROUP BY carrier ORDER BY carrier"
        ).fetchall()
    ]
    recharge_total = conn.execute(
        "SELECT COALESCE(SUM(amount),0) v FROM wallet_entries WHERE entry_type='RECHARGE'"
    ).fetchone()["v"]
    charged_total = conn.execute(
        "SELECT COALESCE(SUM(amount),0) v FROM wallet_entries WHERE entry_type='CHARGE'"
    ).fetchone()["v"]
    held_total = 0
    for r in conn.execute(
        "SELECT authorized_blocks, charged_blocks, price_per_block FROM calls"
        " WHERE status IN ('AUTHORIZED','ACTIVE')"
    ).fetchall():
        held_total += max(0, r["authorized_blocks"] - r["charged_blocks"]) * r["price_per_block"]
    by_status = {
        r["status"]: r["c"]
        for r in conn.execute("SELECT status, COUNT(*) c FROM calls GROUP BY status").fetchall()
    }
    return {
        "recharge_total": recharge_total,
        "charged_total": charged_total,
        "held_total": held_total,
        "available_total": recharge_total - charged_total - held_total,
        "carrier_revenue": carriers,
        "calls_by_status": by_status,
        "identity_holds": recharge_total - charged_total - held_total >= 0,
    }


@app.get("/calls")
def list_calls(account_id: Optional[str] = None, status: Optional[str] = None) -> dict:
    conn = db.get_conn()
    sql = "SELECT * FROM calls WHERE 1=1"
    params: list = []
    if account_id:
        sql += " AND account_id=?"
        params.append(account_id)
    if status:
        sql += " AND status=?"
        params.append(status)
    sql += " ORDER BY selected_at"
    rows = conn.execute(sql, params).fetchall()
    return {"calls": [_call_view(r) for r in rows]}


@app.get("/wallet/entries")
def wallet_entries(account_id: Optional[str] = None) -> dict:
    conn = db.get_conn()
    sql = "SELECT * FROM wallet_entries WHERE 1=1"
    params: list = []
    if account_id:
        sql += " AND account_id=?"
        params.append(account_id)
    sql += " ORDER BY id"
    return {"entries": [dict(r) for r in conn.execute(sql, params).fetchall()]}
