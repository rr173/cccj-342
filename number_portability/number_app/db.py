"""号码管理服务独立 SQLite 持久层（与交换机数据库完全分离）。"""
import os
import sqlite3
import threading

_DB_PATH = os.environ.get("NUMBER_DB", "/workspace/number_portability/data/number.db")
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
-- 号码当前归属（一个号码只归一家运营商）
CREATE TABLE IF NOT EXISTS numbers(
    number      TEXT PRIMARY KEY,
    owner       TEXT NOT NULL,
    endpoint    TEXT NOT NULL,
    generation  INTEGER NOT NULL DEFAULT 0,
    updated_at  TEXT NOT NULL
);

-- 接入点登记（新运营商先准备，再申请切换）
CREATE TABLE IF NOT EXISTS endpoints(
    endpoint    TEXT NOT NULL,
    carrier     TEXT NOT NULL,
    number      TEXT NOT NULL,
    status      TEXT NOT NULL CHECK(status IN ('READY','RETIRED')),
    created_at  TEXT NOT NULL,
    retired_at  TEXT,
    PRIMARY KEY(endpoint, number)
);

-- 携转申请（一批号码一个申请；同批现归属必须相同）
CREATE TABLE IF NOT EXISTS port_requests(
    port_id       TEXT PRIMARY KEY,
    carrier_from  TEXT NOT NULL,
    carrier_to    TEXT NOT NULL,
    endpoint      TEXT NOT NULL,
    status        TEXT NOT NULL CHECK(status IN (
                      'PREPARED','SUBMIT_FAILED','SWITCHING',
                      'SWITCH_SUCCEEDED','SWITCH_FAILED','CANCELLED')),
    cancel_intent INTEGER NOT NULL DEFAULT 0,
    cancel_reason TEXT,
    switch_id     TEXT,
    generation    INTEGER,
    created_at    TEXT NOT NULL,
    updated_at    TEXT NOT NULL,
    decided_at    TEXT
);
CREATE TABLE IF NOT EXISTS port_request_numbers(
    port_id TEXT NOT NULL,
    number  TEXT NOT NULL,
    PRIMARY KEY(port_id, number)
);

-- 管理服务视角的呼叫事实（选择结果以交换机返回为准并落盘）
CREATE TABLE IF NOT EXISTS calls(
    call_id        TEXT PRIMARY KEY,
    number         TEXT NOT NULL,
    carrier        TEXT NOT NULL,
    endpoint       TEXT NOT NULL,
    generation     INTEGER NOT NULL,
    status         TEXT NOT NULL,
    switch_pending TEXT,
    port_id        TEXT,
    selected_at    TEXT NOT NULL,
    confirmed_at   TEXT,
    ended_at       TEXT,
    reason         TEXT
);
CREATE INDEX IF NOT EXISTS idx_calls_ep ON calls(endpoint, status);

-- 归属变更流水：任何归属变化都有代次依据，延迟回调对不上代次即拒绝
CREATE TABLE IF NOT EXISTS ownership_ledger(
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    number      TEXT NOT NULL,
    old_owner   TEXT,
    new_owner   TEXT NOT NULL,
    generation  INTEGER NOT NULL,
    port_id     TEXT,
    at          TEXT NOT NULL
);

-- 延迟/异常回复登记（含被忽略的过期回复）
CREATE TABLE IF NOT EXISTS switch_callbacks(
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    switch_id   TEXT NOT NULL,
    port_id     TEXT NOT NULL,
    status      TEXT NOT NULL,
    generation  INTEGER,
    applied     INTEGER NOT NULL,
    note        TEXT,
    at          TEXT NOT NULL
);
"""


def init_db() -> None:
    with _init_lock:
        get_conn().executescript(SCHEMA)
