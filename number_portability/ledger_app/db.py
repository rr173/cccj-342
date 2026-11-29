"""账务服务独立 SQLite 持久层（账户 / 号码绑定 / 钱包 / 充值 / 通话 / 运营商单价）。

本库只属于账务服务。交换机只能通过 HTTP 访问账务服务，永远不能直接读写这里。

记账模型（金额均为整数）：
- 充值总额 recharge_total = Σ recharges.amount；
- 已发生费用 charged_total   = Σ wallet_entries(CHARGE).amount；
- 未核清占用 held            = Σ 未终止通话的 (已授权段数 - 已计费段数) × 接通时冻结单价；
- 可用余额 available         = recharge_total - charged_total - held >= 0。

「已授权段数」是账务给交换机的时间支用权（秒数按 60 秒向上取整），
「已计费段数」来自交换机实际发生的累计秒数。授权尚未被交换机用完时，
对应金额必须继续留在 held 中，不能借给同账户的另一通电话。
"""
import os
import sqlite3
import threading

_DB_PATH = os.environ.get("LEDGER_DB", "/workspace/number_portability/data/ledger.db")
_init_lock = threading.Lock()
_tls = threading.local()


def get_conn() -> sqlite3.Connection:
    conn = getattr(_tls, "conn", None)
    if conn is None:
        os.makedirs(os.path.dirname(_DB_PATH), exist_ok=True)
        conn = sqlite3.connect(
            _DB_PATH, timeout=30, check_same_thread=False, isolation_level=None
        )
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL")
        conn.execute("PRAGMA foreign_keys=ON")
        conn.execute("PRAGMA busy_timeout=30000")
        _tls.conn = conn
    return conn


SCHEMA = """
-- 账户：开户后为 OPEN；用户明确启用后新接通的呼叫才计费
CREATE TABLE IF NOT EXISTS accounts(
    account_id   TEXT PRIMARY KEY,
    status       TEXT NOT NULL CHECK(status IN ('OPEN','ENABLED')),
    created_at   TEXT NOT NULL,
    enabled_at   TEXT
);

-- 号码绑定：一个账户可绑多个号码，一个号码只能绑一个账户
CREATE TABLE IF NOT EXISTS subscriptions(
    number       TEXT PRIMARY KEY,
    account_id   TEXT NOT NULL REFERENCES accounts(account_id),
    bound_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_sub_account ON subscriptions(account_id);

-- 号码分配（一期绑定一条）：
-- 「号码回收再发放」需要同时记住旧客户的分配与新客户的分配——旧分配在途的
-- 电话继续按旧账户授权/扣费/结算，新客户的新电话按新账户办理。
-- subscriptions 仍表示「当前绑定」（每个号码一行，账户详情用它作答）。
-- 分配的生效秒来自交换机模拟时钟：allocation_effective_clock <= now 的最近一期
-- 即为该号码的当前分配；从未绑定账户的分配 account_id 为 NULL，按未绑定处理。
CREATE TABLE IF NOT EXISTS number_allocations(
    allocation_id          TEXT PRIMARY KEY,
    number                 TEXT NOT NULL,
    account_id             TEXT REFERENCES accounts(account_id),
    effective_clock        INTEGER NOT NULL,
    status                 TEXT NOT NULL CHECK(status IN ('OPEN','SUPERSEDED')),
    opened_operation_id    TEXT,
    superseded_operation_id TEXT,
    label                  TEXT,
    created_at             TEXT NOT NULL,
    superseded_at          TEXT
);
CREATE INDEX IF NOT EXISTS idx_alloc_number ON number_allocations(number, effective_clock);

-- 充值单：按 recharge_id 全局幂等
CREATE TABLE IF NOT EXISTS recharges(
    recharge_id  TEXT PRIMARY KEY,
    account_id   TEXT NOT NULL REFERENCES accounts(account_id),
    amount       INTEGER NOT NULL CHECK(amount >= 0),
    created_at   TEXT NOT NULL
);

-- 运营商每 60 秒单价（正整数），保留历史版本；接通时冻结
CREATE TABLE IF NOT EXISTS carrier_prices(
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    carrier      TEXT NOT NULL,
    price        INTEGER NOT NULL CHECK(price > 0),
    seq          INTEGER NOT NULL,
    effective_at TEXT NOT NULL,
    UNIQUE(carrier, seq)
);

-- 钱包流水：充值与实际扣费；金额可与充值总额逐笔核对
CREATE TABLE IF NOT EXISTS wallet_entries(
    id           INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id   TEXT NOT NULL,
    entry_type   TEXT NOT NULL CHECK(entry_type IN ('RECHARGE','CHARGE')),
    amount       INTEGER NOT NULL,
    call_id      TEXT,
    recharge_id  TEXT,
    carrier      TEXT,
    note         TEXT,
    at           TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_wallet_account ON wallet_entries(account_id, id);
CREATE INDEX IF NOT EXISTS idx_wallet_call ON wallet_entries(call_id);

-- 账务侧通话事实：运营商与单价在接通时冻结，之后调价/携转都不改
CREATE TABLE IF NOT EXISTS calls(
    call_id             TEXT PRIMARY KEY,
    number              TEXT NOT NULL,
    account_id          TEXT NOT NULL,
    carrier             TEXT NOT NULL,
    switch_endpoint     TEXT,
    generation          INTEGER,
    price_per_block     INTEGER NOT NULL,
    status              TEXT NOT NULL CHECK(status IN ('AUTHORIZED','ACTIVE','ENDED','DENIED')),
    authorized_blocks   INTEGER NOT NULL DEFAULT 0,
    charged_blocks      INTEGER NOT NULL DEFAULT 0,
    charged_amount      INTEGER NOT NULL DEFAULT 0,
    last_switch_seconds INTEGER NOT NULL DEFAULT 0,
    stop_reason         TEXT,
    anomaly             TEXT,
    selected_at         TEXT NOT NULL,
    authorized_at       TEXT,
    connected_at        TEXT,
    ended_at            TEXT,
    updated_at          TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_calls_account ON calls(account_id, status);

-- 幂等事件：同一通话同一动作最多落一条（重复授权/用量/挂机不会重复扣费）
CREATE TABLE IF NOT EXISTS call_events(
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    call_id    TEXT NOT NULL,
    event      TEXT NOT NULL,
    dedupe_key TEXT NOT NULL,
    detail     TEXT,
    at         TEXT NOT NULL,
    UNIQUE(call_id, event, dedupe_key)
);

-- 收到的用量通知审计（含重复/延迟/结束后到达的通知）
CREATE TABLE IF NOT EXISTS usage_reports(
    id             INTEGER PRIMARY KEY AUTOINCREMENT,
    call_id        TEXT NOT NULL,
    switch_seconds INTEGER NOT NULL,
    accepted       INTEGER NOT NULL,
    note           TEXT,
    at             TEXT NOT NULL
);
"""


def init_db() -> None:
    with _init_lock:
        conn = get_conn()
        conn.executescript(SCHEMA)
        existing = {
            r["name"] for r in conn.execute("PRAGMA table_info(calls)").fetchall()
        }
        if "allocation_id" not in existing:
            conn.execute("ALTER TABLE calls ADD COLUMN allocation_id TEXT")
        conn.commit()
