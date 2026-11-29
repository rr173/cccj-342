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

-- 号码回收/再发放期间的「新建呼叫闸门」。
-- 停用生效 = 闸门落下；再发放生效 = 闸门抬起并把路由指向新一代分配。
-- 闸门只作用于这个号码：其他号码的呼叫照常选择、互不阻塞。
CREATE TABLE IF NOT EXISTS number_holds(
    operation_id        TEXT PRIMARY KEY,
    number              TEXT NOT NULL CHECK(length(number) > 0),
    allocation_id       TEXT NOT NULL,
    state               TEXT NOT NULL CHECK(state IN ('ACTIVE','RELEASED')),
    effective_clock     INTEGER NOT NULL,
    quarantine_seconds  INTEGER NOT NULL DEFAULT 0 CHECK(quarantine_seconds >= 0),
    reissue_at_clock    INTEGER,
    reissue_operation_id TEXT,
    new_allocation_id   TEXT,
    generation          INTEGER,
    released_clock      INTEGER,
    created_at          TEXT NOT NULL,
    released_at         TEXT
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_hold_active_number
    ON number_holds(number) WHERE state='ACTIVE';
CREATE INDEX IF NOT EXISTS idx_hold_number ON number_holds(number, created_at);

-- 号码当前的账务分配（交换机侧镜像）：选择呼叫时把 allocation_id 固化进 calls，
-- 后续授权/扣费都按这条分配办理。回收再发放只是把它指向新一代分配，
-- 在途呼叫的固化值不变。
CREATE TABLE IF NOT EXISTS number_allocations(
    number        TEXT PRIMARY KEY,
    allocation_id TEXT NOT NULL,
    bound_at      TEXT NOT NULL,
    operation_id  TEXT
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

-- 客服排队：一个接入点至多登记一个队列（登记时指定邀请有效秒数）
CREATE TABLE IF NOT EXISTS call_queues(
    endpoint        TEXT PRIMARY KEY,
    invite_ttl_sec  INTEGER NOT NULL CHECK(invite_ttl_sec > 0),
    created_at      TEXT NOT NULL
);

-- 模拟坐席（只存在于交换机模拟器，不拨号、不发短信）
CREATE TABLE IF NOT EXISTS agents(
    agent_id    TEXT PRIMARY KEY,
    status      TEXT NOT NULL CHECK(status IN ('ONLINE','OFFLINE')),
    created_at  TEXT NOT NULL,
    online_at   TEXT,
    offline_at  TEXT
);

-- 坐席可加入多个队列
CREATE TABLE IF NOT EXISTS agent_queue_membership(
    agent_id   TEXT NOT NULL,
    endpoint   TEXT NOT NULL,
    joined_at  TEXT NOT NULL,
    PRIMARY KEY(agent_id, endpoint)
);
CREATE INDEX IF NOT EXISTS idx_aqm_endpoint ON agent_queue_membership(endpoint);

-- 邀请：一通来电在一个队列里可能先后响多个坐席（拒绝/到期后改派），
-- 同一坐席在来电被多次改派回队列后也可能再次被邀请，因此 (call_id, agent_id)
-- 不加唯一约束。活动态不变量由下方部分唯一索引保证：
--   ① 同一时刻每通来电至多一个未决邀请；
--   ② 同一时刻每个坐席全局至多持有一个未决邀请或一通已接受来电。
CREATE TABLE IF NOT EXISTS invitations(
    invitation_id  TEXT PRIMARY KEY,
    call_id        TEXT NOT NULL,
    endpoint       TEXT NOT NULL,
    agent_id       TEXT NOT NULL,
    state          TEXT NOT NULL CHECK(state IN
                     ('RINGING','ACCEPTED','REJECTED','EXPIRED','REVOKED','COMPLETED')),
    enqueue_seq    INTEGER NOT NULL,
    created_clock  INTEGER NOT NULL,
    expires_clock  INTEGER NOT NULL,
    decided_clock  INTEGER,
    decided_at     TEXT,
    note           TEXT
);
CREATE INDEX IF NOT EXISTS idx_inv_call_agent ON invitations(call_id, agent_id);
CREATE INDEX IF NOT EXISTS idx_inv_agent_state ON invitations(agent_id, state);
CREATE INDEX IF NOT EXISTS idx_inv_call ON invitations(call_id);
CREATE INDEX IF NOT EXISTS idx_inv_state_exp ON invitations(state, expires_clock);
-- ① 每通来电至多一个活动邀请（RINGING/ACCEPTED）
CREATE UNIQUE INDEX IF NOT EXISTS idx_inv_live_call
    ON invitations(call_id) WHERE state IN ('RINGING','ACCEPTED');
-- ② 每个坐席全局至多一个活动邀请（跨所有队列争用同一坐席由数据库兜底）
CREATE UNIQUE INDEX IF NOT EXISTS idx_inv_live_agent
    ON invitations(agent_id) WHERE state IN ('RINGING','ACCEPTED');

-- 模拟时钟（单值，秒）：邀请到期只由推进时钟触发/判定，可确定性演练
CREATE TABLE IF NOT EXISTS sim_clock(
    id      INTEGER PRIMARY KEY CHECK(id = 1),
    now_sec INTEGER NOT NULL DEFAULT 0
);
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

# 客服排队相关后加列：
# - queue_endpoint：来电入队时占用的接入点（与 calls.endpoint 相同，便于按队列查询）；
#   未入队（接入点未登记队列）的来电该列为 NULL，沿用原即时接听方式。
# - queue_state：NONE（未入队）/ QUEUED（等待坐席）/ RINGING（邀请响铃中）/
#   ACCEPTED（坐席已接受，正在接通/待核清）/ CLOSED（离队：挂机/拒绝性终结）。
# - enqueue_seq：全局入队先后，分派时按它决定最早来电。
_QUEUE_COLUMNS = {
    "queue_endpoint": "TEXT",
    "queue_state": "TEXT NOT NULL DEFAULT 'NONE'",
    "enqueue_seq": "INTEGER",
}

# 号码回收/再发放相关后加列：
# - allocation_id：选择瞬间绑定的账务分配（旧客户停用前的分配 / 再发放后的新分配）。
#   接通与后续授权都按这个分配办理；即使号码已经再发放，在途呼叫仍走旧分配。
# - allocation_frozen：选择时该号码正处于停用闸门内（结果只有两种：沿用旧分配，或未绑定）。
#   冻结的呼叫不重查分配，避免在「核清中」被错配到新账户。
_RECYCLE_COLUMNS = {
    "allocation_id": "TEXT",
    "allocation_frozen": "INTEGER NOT NULL DEFAULT 0",
}

# number_holds 后加列：generation = 抬闸时路由进入的新代次
_HOLD_COLUMNS = {
    "generation": "INTEGER",
}


def init_db() -> None:
    with _init_lock:
        conn = get_conn()
        conn.executescript(SCHEMA)
        existing = {r["name"] for r in conn.execute("PRAGMA table_info(calls)").fetchall()}
        for name, decl in {**_BILLING_COLUMNS, **_QUEUE_COLUMNS,
                           **_RECYCLE_COLUMNS}.items():
            if name not in existing:
                conn.execute(f"ALTER TABLE calls ADD COLUMN {name} {decl}")
        hold_existing = {
            r["name"] for r in conn.execute("PRAGMA table_info(number_holds)").fetchall()
        }
        for name, decl in _HOLD_COLUMNS.items():
            if name not in hold_existing:
                conn.execute(f"ALTER TABLE number_holds ADD COLUMN {name} {decl}")
        conn.execute(
            "INSERT OR IGNORE INTO sim_clock(id, now_sec) VALUES(1, 0)"
        )
        conn.commit()
