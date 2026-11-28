# 号码携转路由 + 共享预付费通话系统

三个相互独立、各持独立 SQLite 数据库、只通过真实 HTTP 通信的服务：

| 服务 | 端口 | 数据库 | 职责 |
|---|---|---|---|
| 号码管理服务 `number_app` | 8000 | `data/number.db` | 号码归属、携转申请/取消/核清、接入点生命周期、归属流水 |
| 交换机模拟器 `switch_app` | 8001 | `data/switch.db` | 呼叫路由选择与接入确认、整批切换、按切换 ID 的永久事实、**时间推进与用量** |
| 账务服务 `ledger_app` | 8002 | `data/ledger.db` | 账户、号码绑定、幂等充值、运营商单价、**授权与扣费的唯一裁判** |

交换机**不能直接读写账务库**：所有计费动作都是交换机对账务服务的真实 HTTP 请求
（授权 / 接通 / 用量 / 挂机 / 核清）。三个库表结构互不可见，重启后各自从自己的
SQLite（WAL）恢复。

不接外部电信或支付系统；不发送短信、不拨号、不做提现。接入点（`ap-A-1` 等）
只是路由标签。

## 运行

```bash
pip install -r requirements.txt          # 或使用仓库旁的 .venv
./run_services.sh                          # 启动三个服务并做健康检查
```

### 一键复跑全部演示（推荐）

```bash
.venv/bin/python tests/run_demo.py
```

它会清空三个库 → 启动三服务 → 跑第一阶段 → **保留数据重启三服务** → 跑重启后
核清阶段。两个阶段共 45 项断言，全部通过才返回 0。直接观察计费行为：

```bash
.venv/bin/python tests/demo_billing.py        # 第一阶段（计费 + 携转 + 故障注入）
BILLING_RESTART_CONTEXT='{...}' ./restart_services.sh   # 重启三服务并跑第二阶段
```

### 既有携转演示（保持原语义）

```bash
.venv/bin/python tests/demo_scenario.py       # 31 项
DEMO=port RESTART_CONTEXT='[...]' ./restart_services.sh   # 重启后 4 项
.venv/bin/python tests/test_submit_unknown.py # 4 项
./stop_services.sh
```

## 共享预付费通话：核心纪律与实现位置

### 1. 账户、绑定、充值、单价
- 开户 `POST /accounts`；启用 `POST /accounts/{id}/enable`（幂等）。
- 绑定 `POST /subscribers/bind`：**一个账户可绑多个号码，一个号码只能绑一个账户**；
  同账户重复绑定幂等，换账户 409（`ledger_app/main.py:bind_number`）。
- 充值 `POST /subscribers/recharge`：**按充值单号幂等**，同单号重复提交不重复加钱；
  同单号改金额 409。金额为非负整数。
- 单价 `POST /carriers/price`：运营商每 60 秒单价，正整数，保留历史版本；
  **只影响之后接通的呼叫**（`ledger_app/main.py:set_price`）。
- 号码携转**不转移账户余额**：绑定关系在账务库，携转只改路由归属；
  号码仍绑原账户，余额留在原账户（场景 4.3）。

### 2. 授权是账务服务独占的判断
- 交换机在接通前调 `POST /calls/authorize`。账务在**单个 IMMEDIATE 事务**里
  计算该账户 `available = Σ充值 - Σ扣费 - Σ未用完授权`，够一段才放行；
  不够则 402，交换机把呼叫置 `FAILED`，**未接通不收费**（场景 2.2、3.4）。
- 接通后再调 `POST /calls/connect`，账务立即记入**第一段费用**（接通即一段，
  不足一段也按一段，场景 1.2）。
- 号码未绑定任何账户、或账户尚未启用：账务返回 `billed=false`，呼叫不计费照常放行；
  账户启用后的**新呼叫**才纳入计费（场景 1.8、1.9）。
- **从交换机原有接口直接进入的呼叫同样纳入计费**：计费挂在交换机确认接通上，
  与呼叫从哪个入口选择无关（场景 1.10）。

### 3. 计费规则：向上取整、至少一段、单价冻结
- 按实际累计秒数**向上取整到 60 秒**：60 秒恰为一段，61 秒为两段
  （`ledger_app/main.py:_ceil_blocks`，场景 1.3、1.5）。
- 接通时冻结**单价与运营商**（`calls.price_per_block / calls.carrier`）；
  后续调价、号码携转都不改写这通电话的价格与收入归属（场景 1.6、4.1、4.2）。
- 收入归**呼叫选择时固定的运营商**；各运营商收入可查询、可与总扣费核对。

### 4. 共享余额竞争：支用权不能再给另一通电话
- 同一账户所有号码的通话共享一笔可用余额。
- 账务给交换机的「已授权段数」中尚未被实际用量核销的部分计入 `held`，
  **不能借给同账户的另一通电话**（`_account_totals`）。
- 场景 2.4 用并发抢 3 个首段验证：只有余额允许的呼叫接通，无超支、无双重占用。

### 5. 跨计费段停话：未付费时长绝不先发生
- 交换机只有 `POST /calls/{id}/advance` 能推进时间（模拟器接口，代替真实时钟），
  **只能推进已接通呼叫；重复或更小的目标不重复消耗**（场景 1.4）。
- 每次推进前，交换机先向账务申请覆盖到目标秒数的授权。
  **进入下一计费段前必须取得足额资金**；不足则最多推进到**已付段末秒**
  （`authorized_seconds`），随后**自动结束**呼叫（`switch_app/main.py:_stop_unpaid`）。
- 场景 3.1 验证：只付得起 2 段时推进到 150 秒，交换机停在 120 秒并 `HUNG_UP`，
  只按 120 秒（2 段）收费；未付费的 30 秒从未发生。
- 首段付不起则**不能接通**。
- **正常挂机**按交换机已发生的累计秒数结算（`POST /calls/{id}/hangup`，场景 3.5）。
- 停机/挂机后，`held` 立即归零，**除已发生费用外其余余额继续供同账户其他电话使用**
  （场景 3.3、2.5）。

### 6. 回复可能丢失、重复、延迟、乱序
- **接入确认回复丢失**（交换机已接通，客户端拿不到回复）：交换机已 CONNECTED、
  账务已扣第一段；结果是「未知」，不是「没发生」（场景 5.1、5b）。
- **授权回复丢失**（账务已占用资金，交换机没收到）：呼叫保持 PENDING、资金已占用；
  用同一 `call_id` 重试由账务幂等处理，**不重复占用**，随后正常接通（场景 5b）。
- **用量通知丢失**：账务保持已知占用；交换机重启/核清时补送，追平真实秒数
  （场景 5.2、5.3）。
- **乱序/重复用量**：只对新增段扣费，**不回退、不重复扣**（场景 5.4）。
- **挂机回复丢失**：交换机已 HUNG_UP，账务按真实秒数结算（场景 5.5）。
- **挂机通知丢失**：交换机已结束而账务仍 ACTIVE，占用保留；核清后按真实秒数结算
  并释放（场景 5.7、5.8）。
- **已结束通话不得复活**：迟到的确认/用量/挂机一律拒绝或登记，不再扣费
  （场景 5.6、6.7）。
- 结果未知时**绝不能把仍可能被使用的钱释放给另一通电话**：账务只有在通话
  终止（或核清为未接通）后才把 `held` 归零。

### 7. 金额账与查询
- 恒等式（每账户、全局）：`可用 = Σ充值 - Σ总扣费 - 未核清占用`。
- `GET /accounts/{id}`：可用余额、占用、绑定号码、进行中通话。
- `GET /accounts/{id}/calls`、`GET /calls[/{id}]`：逐通话费用、段数、状态。
- `GET /operations/summary`：充值总额、总扣费、总占用、各运营商收入、通话状态分布。
- `GET /wallet/entries`：逐笔充值与扣费流水，可与充值总额核对（场景 7）。

### 8. 重启可核清
- 三服务所有状态都在各自 SQLite。重启后：
  - 账务仍记得进行中的通话及其占用，不会清零（场景 6.3）；
  - 交换机保留每通呼叫的已发生秒数与同步状态，可继续推进（场景 6.5）；
  - `POST /maintenance/sync-billing` 把未同步事实补送账务并核清（场景 6.4）。
- 已结束通话不会被迟到回复复活。

## 既有携转语义（保持不变）

### 9. 一个号码只归一家；整批申请现归属必须相同
- 申请时校验整批 `owner` 集合恰为 `carrier_from`，否则 409。
- 新运营商必须先 `POST /endpoints/prepare` 为整批准备接入点。

### 10. 整批切换全成或全败；超时不等于失败
- 交换机在单个 `BEGIN IMMEDIATE` 事务内更新整批路由；失败时一条路由都不动。
- 切换单状态机 `EXECUTING -> SUCCEEDED | FAILED`，可按 `switch_id` 永久查询；
  `EXECUTING` 是「结果未知」，不得据此判失败或提前改路由。

### 11. 本地数据库更新 ≠ 交换机已切换；取消意向不能倒写归属
- 管理服务提交后本地即 `SWITCHING`，但归属保持旧运营商；核清到 `SUCCEEDED` 才改写。
- 未交交换机可取消；已交且结果未知只置 `cancel_intent=1`，核清时按交换机事实决定：
  没切则撤销、已切则保留成功携转（`cancel_intent_ignored=true`）。

### 12. 未核清期间两把锁 + 延迟回复防护
- 旧运营商不能对批内号码再发起携转；新运营商接入点不能退役。
- 归属更新带代次；旧申请的迟到回调若代次不高于本地代次只登记不应用。

### 13. 呼叫两阶段：选择固化代次，确认不重查
- `POST /calls/select` 在交换机 IMMEDIATE 事务内读取当前路由，把
  `carrier/endpoint/generation` 固化进 `calls`；`confirm`/`hangup` 只操作该呼叫记录。
- 切换前选择的呼叫永远只向旧接入点确认；切换后选择的只去新接入点。
- 预付费计费叠加在这套语义之上：**在途电话的运营商与单价来自选择时固化值**，
  携转不改写（场景 4.1）。

## 主要 API

账务（:8002）：
`POST /accounts`、`POST /accounts/{id}/enable`、`POST /subscribers/bind`、
`POST /subscribers/recharge`、`POST /carriers/price`、`GET /carriers/prices`、
`POST /calls/authorize`、`POST /calls/connect`、`POST /calls/usage`、
`POST /calls/hangup`、`POST /calls/cancel`、`POST /calls/{id}/reconcile`、
`GET /accounts/{id}`、`GET /accounts/{id}/calls`、`GET /calls[/{id}]`、
`GET /operations/summary`、`GET /wallet/entries`

号码管理（:8000）：
`POST /admin/seed`、`POST /endpoints/prepare`、`POST /endpoints/{ep}/retire`、
`POST /port-requests`、`POST /port-requests/{id}/cancel`、
`POST /port-requests/{id}/reconcile`、`GET /port-requests[/{id}]`、
`POST /calls/select`、`POST /calls/{id}/confirm`、`POST /calls/{id}/hangup`、
`GET /numbers[/{number}]`、`GET /calls`、`GET /diagnostics/generations`、
`GET /ownership/ledger`、`POST /internal/switch-callback`

交换机（:8001）：
`POST /internal/routes`、`POST /calls/select`、`POST /calls/{id}/confirm`、
`POST /calls/{id}/advance`（推进到累计 X 秒）、`POST /calls/{id}/hangup`、
`GET /calls[/{id}]`、`POST /calls/{id}/sync-billing`、
`POST /maintenance/sync-billing`、`POST /switches`、`POST /switches/{id}/execute`、
`GET /switches/{id}`、`GET /switches/by-port/{port_id}`、
`GET /routes/generations`、`GET /endpoints/retire-check`

## 目录

```
number_app/   号码管理服务（独立 DB）
switch_app/   交换机模拟器（独立 DB；计费只经 HTTP 调账务）
ledger_app/   账务服务（独立 DB；账户/绑定/充值/单价/授权/扣费）
tests/        demo_billing.py + run_demo.py（计费全流程与重启核清）
              demo_scenario.py + test_submit_unknown.py（既有携转回归）
data/         三个 SQLite 文件（运行时生成，互不同步表结构）
run_services.sh / stop_services.sh / restart_services.sh
```
