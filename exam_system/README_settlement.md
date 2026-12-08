# 校际费用清算后端(联考批次 → 费用单版本确认 → 清算轮次 → 模拟银行)

联考结束后,各校结清垫付的机房与监考费用。本模块在既有 Python + SQLite(仅标准库)
项目中**新增三个文件**,不改动既有服务:

| 文件 | 角色 | 默认端口 / 环境变量 | 数据库 |
|---|---|---|---|
| `clearing_service.py` | 校际费用清算 HTTP 后端:批次/学校、费用单与版本确认、清算轮次、冲抵计划、银行核实与重启恢复 | `8050` `CLEARING_PORT` | `CLEARING_DB`(默认脚本目录 `clearing.db`) |
| `bank_service.py` | **独立运行、持久保存付款状态的模拟银行**:固定编号指令、分次支付、关闭未付部分、查回结果、丢答复故障钩子 | `8051` `BANK_PORT` | `BANK_DB`(默认脚本目录 `mock_bank.db`) |
| `settlement_common.py` | 纯函数:非负整数分校验、排序冲抵 `net_transfers`、固定指令编号、终态常量 | — | — |

样例 `demo_settlement.py`(三校、真实多进程 HTTP、含断网/重启/更正/反向余额)
与自检 `test_settlement.py`(纯规则 + 并发幂等 + 故障恢复)。

```bash
cd exam_system
python3 demo_settlement.py        # 三校端到端样例(临时空库、自动端口、跑完停进程)
python3 test_settlement.py        # 冲抵规则 + 8 线程并发发起 + 幂等 + 停机/重启自检
```

两个服务也可手工长期运行(各自独立进程、各持一个 SQLite,WAL 持久):

```bash
mkdir -p settle_state
BANK_DB=$PWD/settle_state/bank.db       BANK_PORT=8051 \
  python3 bank_service.py
CLEARING_DB=$PWD/settle_state/clearing.db CLEARING_PORT=8050 \
  BANK_URL=http://127.0.0.1:8051 CLEARING_RECONCILE_INTERVAL=0.7 \
  python3 clearing_service.py
```

---

## 1. 领域规则与算账公式

所有金额都是**非负整数分**(拒绝浮点、负数、布尔、字符串),全程无浮点运算。

- 财务按**联考批次**登记参与学校;费用单挂在批次下,每张单有:
  固定编号 `bill_no`、应付学校 `payable_school`(该出钱的一方)、
  垫付学校 `advancing_school`(先垫付、应收回的一方)、金额 `amount_cents`。
- 费用单按**版本**管理:
  - 登记即 v1,状态 `pending`,须由**应付、垫付两所学校分别确认**;
  - 更正 `POST /bills/{bill_no}/corrections` 给出同一单号的新金额,生成新版本;
    新版本**取代此前仍待确认的版本**(旧 `pending` 版本转 `superseded`);
  - 新版在双方确认前,清算继续沿用上一份 `confirmed` 版本;
  - 最新版本获双方确认后转 `confirmed`,成为该单的生效版本;
  - **从无已确认版本的费用单不纳入清算**;更正金额为 `0` 并确认即**冲销**。
- 发起一轮清算时,以**发起瞬间**各单最新已确认版本为依据,对每所学校:

  ```
  余额 = 应付额(它作为应付学校的已确认单金额合计)
       - 应收额(它作为垫付学校的已确认单金额合计)
       - 此前实际转出金额(以往轮次指令经银行核实的实付合计)
       + 此前实际收到金额(以往轮次指令经银行核实的实收合计)
  ```

  余额为正的学校是净应付方(转出),余额为负的是净应收方(接收)。
  两侧分别按**学校编号字典序升序**,双指针**依次冲抵可结清金额**,
  生成方向固定的转账指令;每条指令编号固定为
  `CLR-{batch_id}-R{round_no}-T{seq:02d}`(如 `CLR-B2026-R1-T01`)。
- 旧轮次的方向、金额、编号与依据快照在创建时冻结;之后确认/更正的费用
  **只影响下一轮**。
- 一个批次同一时间至多有一个活动轮:只有本轮**每笔指令在银行侧都进入终态**
  (`paid` 全额已付 或 `closed` 余款已关闭,此后不能再付款),
  且最终实付总额已由查回核实,轮次才置 `settled`,本批才能发起下一轮。
- 同一发起 `request_id` 重送取回**原轮次**;并发发起(不同请求号)由
  `PROCESS_LOCK` + SQLite `BEGIN IMMEDIATE` + 活动轮门禁串行裁决,
  至多一个轮次、一组不重叠指令,其余返回 `409 round_in_progress`。
- 净额全为零时生成一条 `status=settled、no_transfer=true` 的空轮,
  返回 `note="净额全为零,无需转账"`。

### 三校样例的数字(分)

批次 `B2026`,学校 `S1/S2/S3`:

| 费用单 | 应付 → 垫付 | v1(已确认) | 更正后最终生效 |
|---|---|---:|---:|
| FEE-001 | S2 → S1 | 100000 | v3 = **50000**(经 52000 的 v2 被取代) |
| FEE-002 | S3 → S1 | 60000 | 60000 |
| FEE-003 | S1 → S3 | 40000 | 40000 |
| FEE-004 | S2 → S3 | 15000 | 仅一方确认,**不纳入** |

第一轮依据 v1 算出余额 `S1=-120000, S2=+100000, S3=+20000`,冲抵出:

- `CLR-B2026-R1-T01` S2→S1 **100000**(银行实付 80000:60000+20000,
  余款 20000 关闭 `closed`)
- `CLR-B2026-R1-T02` S3→S1 **20000**(全额 `paid`)

办理期间 FEE-001 更正为 50000 并双方确认。第一轮核清后发起第二轮,
以**真实付款**调整:

```
S1 = 40000 - (50000+60000) - 0        + 100000(前两轮实收 80000+20000) = +30000
S2 = 50000 - 0          - 80000(实付) + 0                                = -30000
S3 = 60000 - 40000      - 20000(实付) + 0                                = 0
```

→ 第二轮唯一指令 `CLR-B2026-R2-T01` **S1→S2 30000**,
即"新费用少于已转出款项"时结出的**正确反向余额**(S2 多付 30000 应退回)。
R2 全额付清后,第三轮三方余额全 0 → 无需转账。

---

## 2. 清算端接口(`clearing_service.py`,默认 8050)

所有写接口接受 JSON;除查询外均需 `request_id`(幂等键,同号重送返回原结果)。
金额字段统一 `amount_cents`(整数分)。

### 2.1 健康与请求结果

```bash
curl -s http://127.0.0.1:8050/health
# {"ok": true, "service": "clearing", "bank_url": "http://127.0.0.1:8051", "db": "..."}

curl -s http://127.0.0.1:8050/requests/R1-INIT
# {"request_id":"R1-INIT","code":200,"response":{ ...当时的轮次响应... }}
```

### 2.2 登记批次与参与学校

`POST /batches`

```bash
curl -s -X POST http://127.0.0.1:8050/batches -H 'Content-Type: application/json' -d '{
  "request_id": "OPEN-B2026",
  "batch_id": "B2026",
  "name": "2026届高三联考费用清算",
  "schools": [
    {"school_id": "S1", "name": "第一中学"},
    {"school_id": "S2", "name": "第二中学"},
    {"school_id": "S3", "name": "第三中学"}
  ]
}'
```

- `schools` 也接受字符串数组 `["S1","S2"]`;学校编号需匹配
  `^[A-Za-z0-9][A-Za-z0-9_-]{0,127}$` 且批内不重复。
- 同 `request_id` 重送 → 原批次响应;同 `batch_id` 换请求号 → `409`。
- `GET /batches/B2026` 返回批次、学校、全部费用单(含版本链)与轮次摘要。

### 2.3 登记费用单

`POST /bills`

```bash
curl -s -X POST http://127.0.0.1:8050/bills -H 'Content-Type: application/json' -d '{
  "request_id": "BILL-FEE-001",
  "batch_id": "B2026",
  "bill_no": "FEE-001",
  "payable_school": "S2",
  "advancing_school": "S1",
  "amount_cents": 100000
}'
```

- 两校必须是本批次已登记学校且不能相同;单号固定、全局唯一(重复 → `409`)。
- 返回费用单视图:`status="awaiting_confirmation"`、`effective_version_no=null`、
  `versions:[{version_no:1, amount_cents:100000, status:"pending", confirmed_by:[]}]`。
- `GET /bills/FEE-001` 查询单详情与全部版本/确认记录。

### 2.4 更正费用(新版本取代待确认版本,金额 0 可冲销)

`POST /bills/{bill_no}/corrections`

```bash
curl -s -X POST http://127.0.0.1:8050/bills/FEE-001/corrections \
  -H 'Content-Type: application/json' -d '{
  "request_id": "CORR-FEE-001-V3",
  "amount_cents": 50000
}'
# 响应在 bill 视图外附带:
# "correction": {"new_version_no": 3, "superseded_versions": [2]}
```

- 每次更正版本号 +1;所有仍 `pending` 的旧版本置 `superseded`;
  已 `confirmed` 的版本不受影响,继续作为生效版直到新版双方确认。
- `amount_cents: 0` 合法;零额版本双方确认后该单贡献为 0(冲销)。

### 2.5 两所学校分别确认

`POST /bills/{bill_no}/confirm`

```bash
# 应付学校 S2 确认最新版本(也可用 "version_no": 3 指定)
curl -s -X POST http://127.0.0.1:8050/bills/FEE-001/confirm \
  -H 'Content-Type: application/json' -d '{"request_id":"CF-F1-S2-V3","school_id":"S2","version_no":3}'
# 垫付学校 S1 确认同一版本
curl -s -X POST http://127.0.0.1:8050/bills/FEE-001/confirm \
  -H 'Content-Type: application/json' -d '{"request_id":"CF-F1-S1-V3","school_id":"S1","version_no":3}'
```

- `school_id` 必须是该单应付/垫付当事校,否则 `403`;
- 确认已被取代的版本 → `409 version ... has been superseded`;
- 同一 (版本, 学校) 重复确认幂等(`already_confirmed:true`),不影响计数;
  同一 `request_id` 重送返回原响应;
- 第二所学校确认时版本置 `confirmed`,`confirmation.version_became_confirmed=true`,
  费用单 `effective_version_no/effective_amount_cents` 随即更新。

### 2.6 发起清算轮次

`POST /batches/{batch_id}/rounds`

```bash
curl -s -X POST http://127.0.0.1:8050/batches/B2026/rounds \
  -H 'Content-Type: application/json' -d '{"request_id":"R1-INIT"}'
```

成功返回(节选):

```json
{
  "round_id": 1, "batch_id": "B2026", "round_no": 1,
  "status": "active", "no_transfer": false,
  "basis": [{"bill_no":"FEE-001","version_no":1,"amount_cents":100000,
             "payable_school":"S2","advancing_school":"S1"}, "..."],
  "balances": {"S1": -120000, "S2": 100000, "S3": 20000},
  "totals": null,
  "transfers": [
    {"transfer_id":"CLR-B2026-R1-T01","seq":1,"from_school":"S2","to_school":"S1",
     "amount_cents":100000,"bank_state":"new","paid_cents":0,"closed_cents":0,
     "payments":[],"events":[{"kind":"round_created", "...": "..."}]},
    {"transfer_id":"CLR-B2026-R1-T02","seq":2,"from_school":"S3","to_school":"S1",
     "amount_cents":20000,"bank_state":"new", "...": "..."}
  ]
}
```

- 同 `request_id` 重送:返回**首次创建时的响应**(原轮次快照);
- 本批已有活动轮(未全部终态核清)时,换请求号发起 → `409`:

  ```json
  {"error":"round_in_progress: ...", "batch_id":"B2026",
   "round_id":1, "round_no":1}
  ```

- 净额全零:HTTP 200,`status:"settled"`,`transfers:[]`,`no_transfer:true`,
  `note:"净额全为零,无需转账"`,`totals` 为零值汇总。

### 2.7 查询清算

```bash
# 轮次详情(每笔指令的银行状态、实付/关余、逐笔付款、状态事件链、轮次汇总)
curl -s http://127.0.0.1:8050/rounds/1

# 批次全部轮次
curl -s http://127.0.0.1:8050/batches/B2026/rounds

# 当前投影余额(最新已确认费用 + 全部已核实实付)与下一轮冲抵预览
curl -s http://127.0.0.1:8050/batches/B2026/balances
```

`GET /rounds/{id}` 会**顺带触发一次银行核实 pass**(与后台线程同一把锁串行),
因此轮询该接口即可驱动并观察收敛;后台线程每 `CLEARING_RECONCILE_INTERVAL`
秒(默认 0.7)自动跑一次,无人查询时也会持续核实。

```bash
# 手动立即执行一次 派发→查回→结轮 的核实 pass(运维/演示用)
curl -s -X POST http://127.0.0.1:8050/reconcile -H 'Content-Type: application/json' -d '{}'
```

轮次 `totals` 在核清后为:

```json
{"transfer_count":2,"instruction_total_cents":120000,
 "paid_total_cents":100000,"closed_total_cents":20000}
```

---

## 3. 模拟银行接口(`bank_service.py`,默认 8051)

独立进程、SQLite 持久;付款状态(`instructions`/`payments`)重启不丢。

### 3.1 受理固定编号指令(幂等)

`POST /transfers`

```bash
curl -s -X POST http://127.0.0.1:8051/transfers -H 'Content-Type: application/json' -d '{
  "transfer_id": "CLR-B2026-R1-T01",
  "from_school": "S2", "to_school": "S1", "amount_cents": 100000
}'
# 首次 201 status=accepted;同一 transfer_id 再提交 → 200 且 "idempotent": true,不建第二单
```

### 3.2 分次支付(付款编号幂等,模拟进度到达)

`POST /transfers/{transfer_id}/pay`

```bash
curl -s -X POST http://127.0.0.1:8051/transfers/CLR-B2026-R1-T01/pay \
  -H 'Content-Type: application/json' \
  -d '{"payment_id":"P-T01-1","amount_cents":60000}'   # → status=partial paid=60000
# 同一 payment_id 重发(重复进度)→ 200 idempotent,paid 不变、payments 只一条
```

超额付款 → `409`;指令已 `closed` 后再付 → `409`。

### 3.3 关闭未付部分

`POST /transfers/{transfer_id}/close`

```bash
curl -s -X POST http://127.0.0.1:8051/transfers/CLR-B2026-R1-T01/close \
  -H 'Content-Type: application/json' -d '{}'
# 余款 40000(本例若已付 60000)记为 closed_cents,status=closed,
# 响应额外带 "closed_now_cents";重复关闭幂等
```

### 3.4 查回办理结果

```bash
curl -s http://127.0.0.1:8051/transfers/CLR-B2026-R1-T01
# {status:"closed", amount_cents:100000, paid_cents:80000,
#  closed_cents:20000, remaining_cents:0, payments:[...]}
curl -s http://127.0.0.1:8051/transfers          # 全部指令
```

银行状态机:`accepted`(已受理未付)→ `partial`(部分实付)→ `paid`(全额付清);
或任意在途状态 → `closed`(未付余款关闭核销,终态)。

### 3.5 故障注入钩子(仅测试/演示)

```bash
# 武装一次性"受理落库但答复丢失":下一条对该编号的 POST 持久化指令后直接断连
curl -s -X POST http://127.0.0.1:8051/admin/faults \
  -H 'Content-Type: application/json' -d '{"drop_accept":["CLR-B2026-R1-T01"]}'
curl -s http://127.0.0.1:8051/admin/faults
curl -s -X POST http://127.0.0.1:8051/admin/faults -H 'Content-Type: application/json' -d '{"clear":true}'
```

---

## 4. 不可靠链路下的核实与不重复扣款

清算端对每条轮内指令持久记录自己的状态与事件链,状态机为:

```
new ──POST 受理成功(或同号幂等返回)──▶ accepted ──查回 partial──▶ partial
  │                                      │                           │
  │ POST 结果不明(断连/超时/5xx/丢答复)  │                           ├─查回 paid──▶ paid(终态)
  ▼                                      │                           └─查回 closed─▶ closed(终态)
pending_verify ──GET 查回 200──▶ 银行权威状态(accepted/partial/paid/closed)
  │
  ├─GET 404(银行可达且确无此号)──▶ 回到 new,以**同一编号**重新受理
  └─GET 不可达/超时/5xx(未知)──▶ 保持原状态与已核实金额,下轮继续查
```

关键保证:

1. **编号固定且全局幂等**:清算永远用轮次创建时确定的 `CLR-{batch}-R{n}-T{seq}`
   向银行受理;银行按 `transfer_id` 去重,即使清算因答复丢失重发 POST,
   银行也返回原指令,不会产生第二笔。
2. **未知不等于未付**:受理 POST 失败/无答复时,本地只置 `pending_verify`
   并记 `dispatch_unknown` 事件与 `dispatch_error`;随后(同一核实 pass 或
   后台/查询触发)用同一编号 `GET` 核实。银行不可达时保留上一次已核实的
   `paid_cents` 与状态(`last_check_error` 留痕),绝不把在途进度当作没付,
   也不新建指令。
3. **以银行权威账为准**:每次查回都采用银行的 `status/paid_cents/closed_cents`
   与逐笔 `payments`(按 `payment_id` 去重落本地 `transfer_payments`);
   付款进度迟到(稍后才查到)或重复(银行侧付款号幂等)都不会重复计付。
4. **恢复与重启**:核实状态、指令号、事件全部在清算 SQLite;银行付款状态在
   银行 SQLite。任一进程停机/重启后,后台线程与 `GET /rounds/{id}`、
   `POST /reconcile` 都会继续按原编号核实;`test_settlement.py` 与
   `demo_settlement.py` 都真实演练了"银行停机→重启、清算重启"。
5. **轮次门禁与核清**:所有指令进入 `paid/closed` 终态(这些状态只能来自
   成功查回)后,`settle_rounds` 才把轮次置 `settled` 并固化
   `totals`(指令额/实付/关余);此后批次才允许发起下一轮。旧轮指令的
   方向、金额、编号永不变更。

---

## 5. 样例与自检

- `python3 demo_settlement.py`:三校 `S1/S2/S3`、批次 `B2026`,自起
  bank + clearing 两个真实进程(临时目录全新库,端口自动避让),10 个阶段、
  数十条断言,完整覆盖:登记/确认/版本取代/丢答复/分次与重复付款/办理期间更正/
  银行停机与双方重启/部分付款后更正结出反向第二轮/零净额第三轮/最终三方对账。
  结束打印状态目录(内含 `bank.db`、`clearing.db` 与日志)供手工复查;
  进程在 `finally` 中全部停止。
- `python3 test_settlement.py`:
  - A 纯函数:排序冲抵、双指针拆分、守恒、符号反转、金额严格解析、编号格式;
  - B 8 线程屏障并发、不同 `request_id` 同时发起首轮 → 恰 1 个 200、7 个 409
    指向同一轮、指令集合唯一;
  - C 同一 `request_id` 4 线程并发重送 → 响应字节一致;
  - D 银行建单/付款幂等;
  - E 丢答复查回、停机不臆测、银行与清算先后重启后核清(含事件链与总额);
  - F 更正额低于已付 → 第二轮 `S1→S2 30000` 反向;
  - G 零额冲销、版本取代与旧版拒确认、未确认单排除、零转账轮。

## 6. 文件清单与取舍

- 仅新增 `settlement_common.py`、`bank_service.py`、`clearing_service.py`、
  `demo_settlement.py`、`test_settlement.py`、`README_settlement.md`,
  并在 `README.md` 增加导航;未改动既有服务与 `httpsrv.py`。
- 写事务沿用项目约定:`PROCESS_LOCK` 串行化写接口 + 每个写事务
  `BEGIN IMMEDIATE`(SQLite 单写者,`timeout=15` + WAL);银行侧用
  进程锁 + `BEGIN IMMEDIATE` 保证建单/付款/关余原子。
- 核实采用**拉取对账**(而非依赖银行回调):在"答复丢失、进度迟到/重复、
  进程重启"下,固定编号 + 幂等查询足以收敛,且不引入回调可达性假设;
  规模面向联考单批次校际清算量级。
