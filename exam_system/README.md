# 学校联合考试扫描阅卷 + 跨校招生补录后端

> **联考检录/机房停用改签**为同框架新增的独立功能,见 [`README_exam.md`](README_exam.md):
> `admin_service.py`(教务,8031)+ `station_service.py`(每考点一个进程,8041)+
> `exam_common.py`(含最优改签求解器),样例 `demo_exam_reassign.py`,自检 `test_exam_solver.py`。
> 仅新增文件,未改动下列既有服务。

> **校际费用清算**为同一框架新增的独立功能,完整接口用法与三校样例见
> [`README_settlement.md`](README_settlement.md):`clearing_service.py`(清算后端,8050)+
> `bank_service.py`(持久化模拟银行,8051)+ `settlement_common.py`(排序冲抵纯函数);
> 样例 `demo_settlement.py`(部分付款后更正费用并结出反向下一轮),自检 `test_settlement.py`。
> 仅新增文件,未改动既有服务与 `httpsrv.py`。

Python + SQLite(仅标准库,无第三方依赖),每个业务服务**独立启停、各持一个数据库**,
彼此只通过真实 HTTP 调用协作。

| 服务 | 文件 | 默认端口 / 环境变量 | 数据库 | 归属 |
|---|---|---|---|---|
| 编目 | `catalog_service.py` | 8001 `CATALOG_PORT` | `CATALOG_DB` | 阅卷方 |
| 阅卷 | `grading_service.py` | 8002 `GRADING_PORT` | `GRADING_DB` | 阅卷方 |
| 招生办 | `admissions_service.py` | 8011 `ADMISSIONS_PORT` | `ADMISSIONS_DB` | 招生办 |
| 学校(每校一个进程) | `school_service.py` | `SCHOOL_PORT` | `SCHOOL_DB` | 各校 |

数据流:
- 阅卷:编目 → 阅卷为单向事件流(outbox → inbox 带回执);阅卷不回传任何信息。
- 补录:招生办开批时**拉取**阅卷 `GET /results` 与本批报名数据,并**拉取**各校项目登记;
  放号只在招生办一侧完成。正式席位变化由招生办用 outbox 推给对应学校
  (校方按事件号幂等、按校内连续序号 `seq` 防乱序)。名额变更由学校提交给招生办。

> 编写约束:两个既有服务的 `httpsrv.py`、业务逻辑、接口和 `demo_three_schools.py` 均未改动;
> 补录只新增文件并复用同一套极简 HTTP 框架。

## 快速开始

```bash
cd exam_system
python3 demo_three_schools.py           # 既有阅卷流程(13 阶段,含断言)
python3 demo_supplement.py              # 跨校补录全流程(6 服务、10 阶段、含断言)
python3 test_supplement_concurrency.py  # 补录并发/幂等/一致性自检
python3 replay_supplement.py --selftest # 在全新空库上重放补录样例并断言结果一致
python3 demo_settlement.py              # 校际费用清算三校样例(银行故障/重启/更正反向轮)
python3 test_settlement.py              # 清算冲抵规则 + 并发发起 + 幂等 + 恢复自检
```

`demo_supplement.py` 与并发自检都是自起的临时/整目录服务,跑完自动停进程;
`--selftest` 用 `tempfile` 起一套新空库重放 `replay_supplement.jsonl`(252 条真实调用),
结束后无论成败都清理进程与临时目录。

## 补录规则实现对照

**开批 `POST /batches`** (`request_id`、`batch_id`、`notify_ttl_s`、`results`、
`sheet_keys`、`preferences`,可选 `schools` 覆盖 `ADMISSIONS_SCHOOLS`)
- `results`:阅卷 `GET /results` 原样或 `{sheets:[...]}`;只取 `status=done` 的 `total`。
- `sheet_keys`:考号 ↔ `sheet_key` **一一对应**(同一考号重复映射 → 409)。
- `preferences`:每考生按偏好排列的项目号;项目号本批唯一、只归一所学校
  (开批时向各校 `/projects` 拉取,跨校重号 → 409;未知项目 → 404;偏好内重复 → 409)。
- **排位依据在开批瞬间冻结**(写入 `basis_at` 和快照);之后阅卷再改分也不影响本批。
- 缺成绩/待评(`status != done` 或汇总里没有该 `sheet_key`)**不发通知**,但仍可退出/查询。
- 快照、排位表、志愿、截止时长全部落库;重复开批 → 409,同一 `request_id` 重送取回原结果。

**放号 `POST /batches/{id}/dispatch`**
- 顺序:总分降序,同分按考号字典序。
- 每名考生同一时间**至多一份有效通知**(`holds` 表唯一约束)。
- 只考虑:未谢绝/未逾期(未被 `closed`)、且**严格比当前正式席位更靠前**的志愿;
  无正式席位时考虑全部符合条件志愿。席位 = `capacity - (有效通知 + 正式录取)`。
- 本轮发出的通知**立即占用**席位(计入 `used`),并在同一事务内落库。

**答复**
- `POST /notices/{id}/accept` / `/decline`(`request_id`)。
- 截止按**服务端时间**判定(可从中断处恢复):每次访问先 `settle_expired()` 把过期通知
  转 `expired`、归还席位、把该考生对项目加入 `closed`(谢绝同理),故本批不再收同项目通知。
- 确认首份通知即**正式录取**。确认升档时,在一个事务内先删旧正式席位并发 `seat_release`,
  再写新正式席位并发 `seat_accept` —— 任何一方查询要么看到旧的、要么看到新的完整状态,
  不会出现"两校同时正式录取"。
- 确认前仍保有原正式席位(查询显示 `acceptance` + `pending_notice`)。
- 考生退出本批 `POST /batches/{id}/candidates/{no}/withdraw`:归还正式席位与未答复通知,
  状态转 `exited`,此后不再放号。

**名额调整(校方 `POST /quota`,招生办 `POST /quota_change`)**
- 增额:立即可用。校方先把请求写入本地 `quota_queue` 再提交;招生办停机时请求保持
  `queued`,后台每 2 秒重试,**恢复联通后自动补办**(可重启用同一 `request_id` 继续办结)。
- 减额:先核实空闲。空闲够 → 直接生效;有在途通知导致无法确认 → 返回 202
  `pending_verification`(不先行减额),校方保持 `awaiting_verification` 并以同一请求编号
  重试,直到办结。
- 同一 `request_id`:招生办返回原办理结果,不会重复增减。

**查询**
- 招生办:考生 `GET /candidates/{no}`(正式席位、`pending_notice`、**历次答复**
  `answers`:通知号/项目/志愿序/状态/创建/截止/答复时间/原因);
  批次 `GET /batches/{id}/state`;按请求号 `GET /requests/{rid}`。
- 校方:`GET /roster`(**正式名册**,招生办可达时以其为准,未完成的交换只显示完整一侧)、
  `GET /usage`(项目名额使用:容量/已用/在途通知/空闲,以招生办账为准)、
  `GET /candidates`、`POST /sync`。招生办停机时返回 `source=local_mirror` + `stale`,
  本地镜像按 `seq` 连续应用,同样不显示未确认状态。

**幂等与重启**
- 招生办所有写接口的 `request_id` 落 `requests` 表;重送回原 code/响应体。
  通知号、临时码都按业务键派生,保证重放可复现。
- 各校 `inbox` 按 `event_id` 去重、按**每校连续 `seq`** 应用;缺口不生效(绝不乱序)。
- 所有状态在 SQLite WAL 落库,重启后保持。

## 主要接口

招生办 `8011`:
- `POST /batches` 开批;`POST /batches/{id}/dispatch` 放号
- `POST /notices/{id}/accept`、`/notices/{id}/decline`
- `POST /batches/{id}/candidates/{no}/withdraw` 退出
- `POST /quota_change`(校方提交)、`GET /quota_change` 结果按 `/requests/{rid}`
- `GET /candidates/{no}`、`GET /batches/{id}/state`、`GET /schools/{sid}/roster|projects`
- `GET /outbox`、`POST /flush`、`GET /requests/{rid}`、`GET /health`
- 测试钩子 `POST /admin/advance_clock`(只推进招生办服务端时钟)

学校 `SCHOOL_PORT`:
- `POST /projects` 登记项目(项目号+名额);`GET /projects`
- `POST /quota` 名额申请(`request_id`);`GET /quota/{rid}`、`GET /quota`
- `POST /inbox` 接收席位事件;`GET /roster`、`GET /usage`、`GET /candidates`、`POST /sync`、`GET /health`

## 跨校补录样例(`demo_supplement.py`)

三校 S1/S2/S3 各一进程,共 6 个服务、11 个阶段:

1. 沿用阅卷流程:8 张答卷 → 推断发卷 → 指派/开卷/评分 → `/results` 8 张 `done`;
2. 三校登记项目(S1: P-A≤1/P-B≤2,S2: P-C≤3/P-D≤3,S3: P-E≤2);
3. 开批:快照 + 一一对应 + 志愿 + 60 秒 TTL;缺成绩 c4 不发通知;重复开批 409;
4. 首次放号:8 份通知,顺序 = 总分降序;P-C/P-D 满额;`D1` 重送不重复占位;
5. 答复:确认 5 份、谢绝 1 份、逾期 1 份(推进服务端时钟);谢绝后再确认 409;逾期归还席位;
6. 第二轮:谢绝/逾期项目不开;c6 升档 P-C(释放 P-D);c8 通知在途;
7. c2 退出归还 P-A;c1 收到升档通知(仍正式在 P-C),确认后原子换位并释放 P-C;
   升档前查两校名册确认无半程状态;重送升档请求取回原 seq;
8. 名额:收回 P-C 空闲;P-E 有在途通知、无空位 → 202 待核实;c8 退出后同请求号办结;
9. 招生办停机 → S1 增额请求持久 `queued` → 恢复自动补办 → 重启招生办状态仍在 →
   c9 用新席位升档 P-A 并释放 P-B;P-B 收回 1 席,重送不重复减额;
10. 阅卷侧改分不影响已冻结依据;D6 重送原结果;S1 重启名册保持;校方查询退镜像;
    席位事件重送去重;招生办/校方查询 + 跨校一致性;最终 6 名录取 3 名退出/未放号。

**最终**:c1→P-A, c3→P-E, c5→P-B, c6→P-C, c7→P-D, c9→P-A;
c2(退出)、c4(缺成绩)、c8(退出)未录取。项目使用与各校名额见断言。

## 说明与取舍

- 排位与名额占用是"每批全局单点",招生办用 `BEGIN IMMEDIATE` 串行化写事务
  (SQLite 单写者),足以支撑校际补录这种量级;更大规模需换真正的并发数据库。
- 校方名册是招生办正式状态的镜像 + 事件回放;招生办可达时查询直接读权威账,
  不可达时退回本地镜像并显式 `stale`,避免把"未完成的交换"当作已确认。
- 减额只在自己账上"空闲不足"时才转 `pending_verification`/`rejected`;在途通知若已逾期,
  访问即先结算,故同一请求号重试总能收敛。
- 既有阅卷/编目服务与其样例保持原样;补录样例为便于断言使用了招生办测试钩子推进时钟。

## 校际费用清算(新增,详见 [`README_settlement.md`](README_settlement.md))

联考结束后结清各校垫付的机房/监考费,新增两个独立进程 + 一个纯函数模块,
各持 SQLite、只通过真实 HTTP 协作:

| 服务 | 文件 | 默认端口 / 环境变量 | 数据库 | 归属 |
|---|---|---|---|---|
| 清算后端 | `clearing_service.py` | 8050 `CLEARING_PORT` | `CLEARING_DB` | 联考办财务 |
| 模拟银行 | `bank_service.py` | 8051 `BANK_PORT` | `BANK_DB` | 资金通道(独立运行、持久付款状态) |
| 冲抵纯函数 | `settlement_common.py` | — | — | — |

- 财务按批次登记参与学校与费用单(固定单号、应付校、垫付校、非负整数分);
  费用单按版本管理,更正生成新版本并取代此前待确认版本,由两所学校分别确认;
  双方确认前沿用上一份已确认版本,无已确认版本的单不纳入,金额改 0 确认即冲销。
- 发起轮次以发起时已确认费用为依据,按
  `余额=应付-应收-此前实转+此前实收` 算账;正余额校(编号升序)向负余额校
  (编号升序)双指针依次冲抵,指令编号 `CLR-{批次}-R{轮}-T{序}` 固定不可变;
  同 `request_id` 重送取回原轮,并发发起由事务+活动轮门禁保证不产生重叠指令;
  上一轮全部指令在银行终态(`paid`/`closed`)且实付总额核清后才允许下一轮;
  净额全零返回"无需转账"。
- 清算端区分 `new/pending_verify/accepted/partial/paid/closed`:受理答复丢失、
  付款进度迟到/重复、银行或清算重启后,一律按原固定编号查回核实,银行按编号与
  `payment_id` 幂等,做到不重复扣款、不把未知当未付;银行支持分次支付、关闭
  未付部分、查回结果与丢答复故障钩子。
- 关键样例:`demo_settlement.py` 三校 10 阶段真实 HTTP——部分付款 80000 后
  费用由 100000 更正为 50000 并在银行办理期间确认,第一轮关余 20000、
  经停机/重启核清,第二轮结出反向指令 `S1→S2 30000`,第三轮零净额。
  `test_settlement.py` 锁定冲抵规则、8 线程并发发起、同号重放与全部故障恢复不变量。
