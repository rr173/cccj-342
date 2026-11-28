# 号码携转路由演练系统

两个相互独立、各持独立 SQLite 数据库、通过真实 HTTP 通信的服务：

| 服务 | 端口 | 数据库 | 职责 |
|---|---|---|---|
| 号码管理服务 `number_app` | 8000 | `data/number.db` | 号码归属、携转申请/取消/核清、接入点生命周期、归属流水 |
| 交换机模拟器 `switch_app` | 8001 | `data/switch.db` | 呼叫路由选择与接入确认、整批切换、按切换 ID 的永久事实 |

不发送短信、不拨打外部号码；接入点（`ap-A-1` 等）只是路由标签。

## 运行

```bash
pip install -r requirements.txt          # 或使用仓库旁的 .venv
./run_services.sh                          # 启动两个服务并做健康检查
.venv/bin/python tests/demo_scenario.py    # 演练第一阶段（31 项断言）
# 按输出提示：
RESTART_CONTEXT='[...]' ./restart_services.sh   # 重启两服务并跑重启后核清（4 项断言）
.venv/bin/python tests/test_submit_unknown.py   # 提交结果未知路径补测（4 项断言）
./stop_services.sh
```

## 核心纪律与实现位置

### 1. 一个号码只归一家；整批申请现归属必须相同
- 申请时校验整批 `owner` 集合恰为 `carrier_from`，否则 409（`number_app/main.py:create_port_request`）。
- 新运营商必须先 `POST /endpoints/prepare` 为整批准备接入点，才能申请。

### 2. 整批切换全成或全败；超时不等于失败；可按切换 ID 查事实
- 交换机在**单个 `BEGIN IMMEDIATE` 事务**内更新整批号码路由（`switch_app/main.py:execute_switch`），
  失败时一条路由都不动（见演练中的原子性验证）。
- 切换单状态机：`EXECUTING -> SUCCEEDED | FAILED`，`GET /switches/{id}` 永久可查；
  `EXECUTING` 是“结果未知”，任何一方都不得据此判失败或提前改路由。

### 3. 本地数据库更新 ≠ 交换机已切换
- 管理服务提交后本地即进入 `SWITCHING`，但 `numbers.owner` 保持旧运营商；
  只有 `POST /port-requests/{id}/reconcile` 向交换机拉到 `SUCCEEDED` 事实后才改写归属并记流水。
- 提交时 HTTP 异常（响应丢失）标 `SUBMIT_FAILED`，核清时走 `/switches/by-port/{port_id}`
  反查交换机，避免“其实已收到却被当成没切”。

### 4. 取消意向不能倒写归属
- 未交交换机（`PREPARED`）：取消直接生效为 `CANCELLED`。
- 已交且结果未知（`SWITCHING`/`SUBMIT_FAILED`）：只置 `cancel_intent=1`，归属一字不动。
- 核清时：
  - 交换机 `FAILED`/无单 → 有意向则 `CANCELLED`，无意向则 `SWITCH_FAILED`；归属不变。
  - 交换机 `SUCCEEDED` → 无论是否有意向都保留成功携转（`cancel_intent_ignored=true`）。

### 5. 未核清期间的两把锁
- 旧运营商不能对批内任一号码发起另一份携转（申请接口 409）。
- 新运营商接入点不能退役（`retire` 接口检查未决引用 + 交换机占用，409）。

### 6. 呼叫两阶段：选择固化代次，确认不重查
- `POST /calls/select` 在交换机的 IMMEDIATE 事务内读取当前路由，
  把 `carrier/endpoint/generation` 连同唯一 `call_id` **固化**进 `calls` 表。
- 之后的 `confirm`/`hangup` 只操作该呼叫记录，绝不重新查 `routes`，因此：
  - 切换前选择的呼叫永远只向旧接入点确认；
  - 切换后选择的呼叫只去新接入点。
- 选择与切换在同一 SQLite 库上以 IMMEDIATE 事务互斥，先后明确，
  不存在“读到半切换状态”的呼叫（场景 5 以 6+6 两批呼叫夹住切换点验证）。
- 已选未接入（PENDING）与已接通（CONNECTED）的呼叫持续占用旧接入点，
  直到明确 FAILED 或 HUNG_UP，接入点退役检查才可能放行。
- 切换执行期间呼叫不中断；若管理侧结果未知，选择结果以交换机权威响应为准
  （响应中带 `switch_pending` 提示涉及的切换单），不返回未经证实的新路由。

### 7. 多次携转与延迟回复防护
- 成功终态后可从当前归属发起下一次携转。
- 归属更新带代次；旧申请的迟到回调若代次不高于本地代次，只登记不应用
  （`switch_callbacks.applied=0`），归属不被倒写（场景 6）。

### 8. 重启可核清
- 两服务所有状态均在各自 SQLite（WAL 模式）。重启后：
  - 管理侧仍是 `SWITCHING`、交换机侧仍是 `EXECUTING`；
  - 交换机执行后通过真实 HTTP 回调 `POST /internal/switch-callback`，
    回调与人工核清走同一条幂等事实路径。

## 主要 API

号码管理（:8000）：
`POST /admin/seed`、`POST /endpoints/prepare`、`POST /endpoints/{ep}/retire`、
`POST /port-requests`、`POST /port-requests/{id}/cancel`、
`POST /port-requests/{id}/reconcile`、`GET /port-requests[/{id}]`、
`POST /calls/select`、`POST /calls/{id}/confirm`、`POST /calls/{id}/hangup`、
`GET /numbers[/{number}]`、`GET /calls`、`GET /diagnostics/generations`、
`GET /ownership/ledger`、`POST /internal/switch-callback`

交换机（:8001）：
`POST /internal/routes`、`POST /calls/select`、`POST /calls/{id}/confirm`、
`POST /calls/{id}/hangup`、`GET /calls[/{id}]`、
`POST /switches`、`POST /switches/{id}/execute`、
`GET /switches/{id}`、`GET /switches/by-port/{port_id}`、
`GET /routes/generations`、`GET /endpoints/retire-check`

## 目录

```
number_app/   号码管理服务（独立 DB）
switch_app/   交换机模拟器（独立 DB）
tests/        demo_scenario.py 全流程演练；test_submit_unknown.py 提交未知补测
data/         两个 SQLite 文件（运行时生成，互不同步表结构）
run_services.sh / stop_services.sh / restart_services.sh
```
