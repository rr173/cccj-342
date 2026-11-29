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
.venv/bin/python tests/run_demo.py          # 预付费计费 + 携转 + 故障注入（45 项，含重启核清）
.venv/bin/python -I tests/run_cc_demo.py    # 客服排队/分派（51 项，含重启续办）
.venv/bin/python -I tests/run_recycle_demo.py  # 号码回收/隔离/再发放（43 项，含重启续办）
```

`run_demo.py` 会清空三个库 → 启动三服务 → 跑第一阶段 → **保留数据重启三服务** →
跑重启后核清阶段，全部通过才返回 0。客服演示 `run_cc_demo.py` 同样两阶段复跑。
直接观察计费行为：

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

## 客服排队与分派（contact center）

在交换机模拟器内新增一套可通过 HTTP 演练的排队/分派能力，全部状态落在交换机自己的
SQLite，重启可恢复；只用模拟坐席和已有的通话、账务服务，不拨号、不接外部电信系统。

### 14. 队列登记与入队
- `POST /contact-center/queues`：一个接入点至多登记一个客服队列，登记时指定
  **邀请有效秒数（正整数）**；重复登记 409。
- 来电在**选择路由瞬间**按固化的接入点决定是否入队（两条现有呼叫入口
  `号码管理 /calls/select` 与 `交换机 /calls/select` 都适用）：
  - 接入点登记了队列 → 来电 `queue_state=QUEUED` 等待坐席，取得全局 `enqueue_seq`；
  - 没登记队列 → `queue_state=NONE`，沿用原即时接听方式，行为与原来完全一致。
- 号码携转后：**已选路的来电继续留在原接入点/原队列**；后来才选路的来电用新接入点。
  等待或响铃中的来电仍占用其原接入点（退役检查仍把 PENDING 计为占用）。
- 入队来电**不能用普通 `POST /calls/{id}/confirm` 绕过坐席接受**（返回 409
  `agent_accept_required`，号码管理入口同样被挡）。

### 15. 坐席、席位与全局唯一占用
- `POST /contact-center/agents/online`（可带 `queues` 一次加入多个队列）、
  `POST /contact-center/agents/{id}/offline`、`POST /contact-center/agents/{id}/queues`、
  `GET /contact-center/agents[/{id}]`。
- 坐席可加入多个队列，但**全局同一时刻最多处理一个邀请或一通通话**。该不变量由
  SQLite 部分唯一索引兜底（`idx_inv_live_agent`），并发分派也不会发出两个活动邀请。
- 席位在三种情况下释放（坐席仍在线即可接新邀请）：**接入失败、正常挂机、因余额停话**。
  释放时活动邀请收口为 `COMPLETED`（记录保留可查），来电 `queue_state=CLOSED`。

### 16. 分派纪律
- `POST /contact-center/dispatch`：按**全局入队先后**（`enqueue_seq`）扫描，给**最早
  存在合适空闲坐席**的来电发一个邀请；更早的来电暂时没有可用坐席时，先处理后面的来电。
- 合适坐席 = 在线 + 加入了该队列 + 当前全局空闲 + 此前未拒绝/未答过本来电；
  多个坐席可接同一来电时**按坐席 ID 升序**选人。
- 每通来电同一时刻至多一个活动邀请（部分唯一索引 `idx_inv_live_call` 兜底）。

### 17. 邀请的接受、拒绝、到期与下线
- `POST /contact-center/invitations/{id}/accept|reject`、
  `GET /contact-center/invitations[/{id}]`。
- **拒绝或到期未答**：来电保留原排队顺序（`enqueue_seq` 不变）回到 `QUEUED`，
  且不再向该坐席重发**本来电**的邀请；该坐席仍可接别的来电。
- **模拟时钟**驱动到期：`POST /contact-center/clock/advance`（秒，单调不减）。
  推进后已到 `expires_clock` 的 RINGING 邀请立即 `EXPIRED`；即使没先触发分派，
  **到达截止时刻的那次接受也会被即时判到期**（409 `invitation_expired`）。
- **坐席下线**撤销其未接受（RINGING）的邀请（`REVOKED`），来电重新可分派；
  已接受的来电继续由该坐席处理到结束，下线坐席不接新邀请。
- 来电方通过**原有挂机入口** `POST /calls/{id}/hangup` 离队：等待/响铃中挂机
  从未接通、不收费，响铃邀请被撤销。

### 18. 接受即走原预付费接通；结果未知时席位保留
- 坐席接受后用**原 call_id、原固化路由**复用既有 `_confirm_core` 接通路径，
  授权/扣费规则与普通来电完全一致；等待、邀请、未实际接通均不收费。
- **接受先落盘**（邀请 `ACCEPTED`、席位占住），再做账务 HTTP：
  - 接通回复丢失（504）或授权暂不确定（503）：呼叫保持 PENDING、**席位绝不借给
    另一通来电**；用同一邀请重试由账务按 call_id 幂等处理，不重复占用。
  - 一通来电待核清**不阻止其他空闲坐席**接听别的来电。
  - 一旦交换机确认接入失败、正常挂机或因余额停话，席位立即重新可分派。
- 迟到/重复的接受/拒绝不能替另一个邀请接通，也不能使已结束的来电恢复
  （非 RINGING 邀请一律 409；已结束来电的重复挂机幂等不重复收费）。

### 19. 重启可查询、可续办
- 队列、坐席、成员关系、邀请（含 RINGING/ACCEPTED）、模拟时钟、来电排队状态全部在
  交换机 SQLite。重启后 `GET /contact-center/queue-calls`、
  `GET /contact-center/invitations`、`GET /contact-center/agents/{id}` 仍可查询，
  并可继续 `dispatch`、接受邀请与对未决接听 `sync-billing` 核清。

### 20. 客服演示（可复跑）
```bash
.venv/bin/python -I tests/run_cc_demo.py
# 或分两步：
.venv/bin/python -I tests/demo_contact_center.py
DEMO=contact CC_RESTART_CONTEXT='{...}' ./restart_services.sh
```
覆盖：跨队列争用同一坐席、邀请到期后的改派、接通结果未知时席位的保留与释放、
拒绝保序、下线语义、等待中挂机离队、模拟时钟边界，以及重启后查询/续分派/核清。

## 号码回收、隔离与再发放（number recycling）

运营商把销户号码回收、隔离一段时间后再发给下一位客户。全部通过 HTTP 演练，
三个服务仍各持自己的 SQLite：号码管理保存生命周期与操作编号台账，交换机保存
共用模拟时钟、停用闸门与路由/分配镜像，账务保存每一期分配对应的账户。
**发放后的账号归属由账务判定，交换机选择呼叫时把分配固化为呼叫属性**，因此在途
电话不会因为号码换人而改扣别人的钱。

### 21. 停用、隔离、可发放时间
- `POST /numbers/{number}/deactivate`（停用/回收）：
  `operation_id`、旧分配 `allocation_id`、`effective_at_clock`（停用生效的模拟秒）、
  `quarantine_seconds`（**正整数**隔离秒数）。可发放时间 = `effective_at_clock +
  quarantine_seconds`。
- 停用生效后到再发放生效前，**两条呼叫入口**（`号码管理 /calls/select` 与
  `交换机 /calls/select`）都对该号码返回 409 `number_not_in_service`；
  其他号码的呼叫完全不受影响（没有全局锁）。
- `GET /numbers/{number}/lifecycle`：生命周期、可发放时间、是否已到可发放时刻、
  账务侧当前分配；`GET /numbers/{number}/allocation`：当前分配＋交换机闸门镜像。
- `POST /clock/advance`、`GET /clock`：与交换机客服时钟**共用的模拟时钟**（单调不减）；
  到点的再发放闸门会自动、幂等地抬起。

### 22. 再发放：同一运营商 → 另一个已有预付费账户
- `POST /numbers/{number}/reissue`：`operation_id`、新分配 `allocation_id`、
  `new_account_id`。新账户必须存在且已启用（由账务判定）。
- 到达可发放那一秒即可再发放；未到则 409 `number_still_quarantined` 并给出
  `reissue_at_clock / remaining_seconds`。
- 再发放生效 = 账务写入新一代分配并绑定新账户 + 交换机抬起闸门把路由/分配指向新一代
  （接入点沿用停用前的那个，只有代次前进）。**同一号码可以反复回收再发放。**
- 新呼叫使用新账户；**旧账户的余额、在途占用与历史费用留在原账户**，不随号码转移。
- 账户详情 `GET /accounts/{id}` 的 `numbers` 只列出「模拟时钟此刻生效的分配」仍归它的
  号码；`all_bound_numbers` 保留历史绑定，`numbers_bound_elsewhere_now` 说明哪些号码
  此刻已因再发放归别人。

### 23. 在途电话跨再发放仍按旧分配
- 交换机在选择呼叫的同一 `IMMEDIATE` 事务里固化 `allocation_id`；停用闸门落下时，
  对停用前已选路、尚在排队/未首次申请扣费的呼叫回填旧分配并冻结。
- 再发放后这通电话继续沿原流程接通、授权、扣费、结算，**全部记在旧分配/旧账户**；
  旧划分从未绑定账户的，仍按**未绑定**处理（不计费放行，账务侧没有该呼叫）。
- 冻结的呼叫不再重查分配，避免核清时被错配到新账户。

### 24. 操作编号、并发与携转约束
- 停用/再发放都带 `operation_id`：重送同参返回原结果（`replay=true`），
  复用编号但改任何参数 → 409 `operation_id_conflict`；`GET /operations/{id}`
  可按编号查询（重启后仍可查）。
- 两个新账户同时申请同一号码：生命周期行 + 部分唯一索引保证**至多一个成功**，
  失败者在任何账务/交换机副作用前被拒（`number_reissue_in_progress`）。
- 号码有未决携转（PREPARED/SWITCHING/SUBMIT_FAILED）时不能停用
  （409 `number_has_pending_port`）；停用/隔离/再发放中的号码不能发起携转
  （409 `number_in_lifecycle`）。再发放后的在用号码仍可携转，**携转不换账户**。

### 25. 回复丢失/重启：可查询、可续办核清
- 再发放的账务或交换机一步「结果未知」时，本地保留 `REISSUE_PENDING` 与操作台账，
  HTTP 返回 502；`GET /operations/{id}` 显示未决，`POST /operations/{id}/settle`
  幂等续办核清（缺哪步补哪步，绝不重复抬闸/重复分配）。
- 核清期间：号码仍被闸门挡住（新呼叫 409，不会进入尚未配好账务的分配），
  但这个未决操作**不阻塞任何其他号码**的呼叫。
- 演练开关 `inject_failure: "ledger" | "switch"` 可复现这两种「回复丢失」。

### 26. 号码回收演示（可复跑）
```bash
.venv/bin/python -I tests/run_recycle_demo.py
# 或分两步：
.venv/bin/python -I tests/demo_number_recycle.py
DEMO=recycle RECYCLE_RESTART_CONTEXT='{...}' ./restart_services.sh
```
覆盖：停用前选路、再发放后才接通的电话最终扣在旧账户；旧分配从未绑定账户仍按未绑定；
隔离期间两条入口都拒绝且不阻塞其他号码；可发放时间边界；操作幂等/冲突；反复回收再发放；
携转约束与携转不换账户；并发再发放至多一个成功；再发放一步结果未知 + 重启后 settle 核清。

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
`GET /operations/summary`、`GET /wallet/entries`、
`POST /allocations`（开启/接管一期分配）、
`POST /allocations/{id}/effective`、`GET /allocations/{id}`、
`GET /numbers/{number}/allocations`（当前分配＋历史）

号码管理（:8000）：
`POST /admin/seed`、`POST /endpoints/prepare`、`POST /endpoints/{ep}/retire`、
`POST /port-requests`、`POST /port-requests/{id}/cancel`、
`POST /port-requests/{id}/reconcile`、`GET /port-requests[/{id}]`、
`POST /calls/select`、`POST /calls/{id}/confirm`、`POST /calls/{id}/hangup`、
`GET /numbers[/{number}]`、`GET /calls`、`GET /diagnostics/generations`、
`GET /ownership/ledger`、`POST /internal/switch-callback`、
`POST /numbers/{number}/allocations`（登记当前分配）、
`POST /numbers/{number}/deactivate`、`POST /numbers/{number}/reissue`、
`GET /numbers/{number}/lifecycle`、`GET /numbers/{number}/allocation`、
`GET /operations/{id}`、`POST /operations/{id}/settle`、
`POST /clock/advance`、`GET /clock`

交换机（:8001）：
`POST /internal/routes`、`POST /calls/select`、`POST /calls/{id}/confirm`、
`POST /calls/{id}/advance`（推进到累计 X 秒）、`POST /calls/{id}/hangup`、
`GET /calls[/{id}]`、`POST /calls/{id}/sync-billing`、
`POST /maintenance/sync-billing`、`POST /switches`、`POST /switches/{id}/execute`、
`GET /switches/{id}`、`GET /switches/by-port/{port_id}`、
`GET /routes/generations`、`GET /endpoints/retire-check`、
`POST /internal/allocations`（落闸/抬闸）、`POST /internal/allocations/mirror`、
`GET /internal/allocations/{number}`、`POST /internal/allocations/{number}/activate`、
`POST /internal/allocations/{number}/clock`、`POST /calls/{id}/allocation`（核清补录分配）

交换机客服排队（:8001，contact center）：
`POST /contact-center/queues`、`GET /contact-center/queues`、
`POST /contact-center/agents/online`、`POST /contact-center/agents/{id}/offline`、
`POST /contact-center/agents/{id}/queues`、`GET /contact-center/agents[/{id}]`、
`POST /contact-center/dispatch`、
`POST /contact-center/invitations/{id}/accept`、
`POST /contact-center/invitations/{id}/reject`、
`GET /contact-center/invitations[/{id}]`、
`POST /contact-center/clock/advance`、`GET /contact-center/clock`、
`GET /contact-center/queue-calls`

## 目录

```
number_app/   号码管理服务（独立 DB）
switch_app/   交换机模拟器（独立 DB；计费只经 HTTP 调账务）
               内含 contact_center.py（客服排队/分派路由）、queue_helpers.py（共用持久化辅助）
ledger_app/   账务服务（独立 DB；账户/绑定/充值/单价/授权/扣费）
tests/        demo_billing.py + run_demo.py（计费全流程与重启核清）
              demo_contact_center.py + run_cc_demo.py（客服排队/分派与重启续办）
              demo_number_recycle.py + run_recycle_demo.py（号码回收/隔离/再发放与重启核清）
              demo_scenario.py + test_submit_unknown.py（既有携转回归）
data/         三个 SQLite 文件（运行时生成，互不同步表结构）
run_services.sh / stop_services.sh / restart_services.sh
```
