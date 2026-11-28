"""交换机独立 SQLite 持久层。

设计要点：
- 每个连接关闭 autocommit，写操作显式 BEGIN/COMMIT；
- 单库写入串行化（busy_timeout + IMMEDIATE 事务），保证
  「一次呼叫选择」与「一次整批切换」之间有明确先后；
- 重启后路由代次、切换单、呼叫事实全部仍在，可继续核清。
"""
import os
import sqlite3
import threading
from contextlib import contextmanager

_DB_PATH = os.environ.get("SWITCH_DB", "/workspace/number_portability/data/switch.db")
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
CREATE TABLE IF NOT EXISTS routes(
    number      TEXT PRIMARY KEY,
    carrier     TEXT NOT NULL,
    endpoint    TEXT NOT NULL,
    generation  INTEGER NOT NULL
);

-- 交换机视角的整批切换单（全成或全败）
CREATE TABLE IF NOT EXISTS switch_orders(
    switch_id     TEXT PRIMARY KEY,
    port_id       TEXT NOT NULL UNIQUE,
    carrier_from  TEXT NOT NULL,
    carrier_to    TEXT NOT NULL,
    endpoint      TEXT NOT NULL,
    status        TEXT NOT NULL CHECK(status IN ('EXECUTING','SUCCEEDED','FAILED')),
    gen_new       INTEGER,
    reason        TEXT,
    created_at    TEXT NOT NULL,
    decided_at    TEXT
);
CREATE TABLE IF NOT EXISTS switch_order_numbers(
    switch_id TEXT NOT NULL,
    number    TEXT NOT NULL,
    PRIMARY KEY(switch_id, number)
);

-- 呼叫选择事实：选择瞬间固化运营商/接入点/代次，确认阶段绝不重查归属
-- billing_* 列记录交换机与账务服务之间的同步状态（账务库由账务服务独占，
-- 交换机只保存「我是否已确认对方落账」的本地镜像，绝不直接读写账务库）。
CREATE TABLE IF NOT EXISTS calls(
    call_id       TEXT PRIMARY KEY,
    number        TEXT NOT NULL,
    carrier       TEXT NOT NULL,
    endpoint      TEXT NOT NULL,
    generation    INTEGER NOT NULL,
    status        TEXT NOT NULL CHECK(status IN ('PENDING','CONNECTED','FAILED','HUNG_UP')),
    switch_pending TEXT,
    selected_at   TEXT NOT NULL,
    confirmed_at  TEXT,
    ended_at      TEXT,
    reason        TEXT
);
CREATE INDEX IF NOT EXISTS idx_calls_endpoint_status ON calls(endpoint, status);
CREATE INDEX IF NOT EXISTS idx_calls_number ON calls(number);
"""

# 后加列：沿用已有数据库时自动补齐，避免破坏既有携转数据
_BILLING_COLUMNS = {
    "billing_status": "TEXT NOT NULL DEFAULT 'NONE'",
    "billing_sync": "TEXT NOT NULL DEFAULT 'SYNCED'",
    "ledger_authorized_seconds": "INTEGER NOT NULL DEFAULT 0",
    "ledger_charged_amount": "INTEGER NOT NULL DEFAULT 0",
    "elapsed_seconds": "INTEGER NOT NULL DEFAULT 0",
    "ledger_note": "TEXT",
}


def init_db() -> None:
    with _init_lock:
        conn = get_conn()
        conn.executescript(SCHEMA)
        existing = {r["name"] for r in conn.execute("PRAGMA table_info(calls)").fetchall()}
        for name, decl in _BILLING_COLUMNS.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE calls ADD COLUMN {name} {decl}")
        conn.commit()
