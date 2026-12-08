# 联考检录 + 机房停用改签后端

教务与各考点**各自独立进程、各持一个 SQLite**,只通过真实 HTTP 协作;考点与教务断网时,
仍能在本地为"已下发且仍有效"的预约检录。仅用 Python 标准库,沿用 `httpsrv.py` 极简框架。

| 服务 | 文件 | 默认端口 / 环境变量 | 数据库 | 归属 |
|---|---|---|---|---|
| 教务 | `admin_service.py` | 8031 `EXAM_ADMIN_PORT` | `EXAM_ADMIN_DB` | 教务/联考办 |
| 考点(每站一个进程) | `station_service.py` | 8041 `EXAM_STATION_PORT` | `EXAM_STATION_DB` | 各考点 |
| 共用工具/求解器 | `exam_common.py` | — | — | — |

考点另用 `EXAM_STATION_ID`(站点编号)、`EXAM_ADMIN_URL`(教务地址)。

## 运行

```bash
python3 test_exam_solver.py      # 改签求解器纯函数自检(容量/转场/条件/字典序/多科目)
python3 demo_exam_reassign.py    # 跨考点端到端样例(3 进程、真实 HTTP、断网/重启、含断言)
```

样例用 `tempfile` 起一套全新空库,结束后自动停进程;状态目录会打印出来供手工复查。

## 数据模型要点

- 时间在库内统一为"开批当日 00:00 起的分钟数"(整数),接口同时接受 `HH:MM`/ISO 字符串,
  查询返回分钟数与 `HH:MM`。区间为半开 `[start, end)`,**首尾相接不算重叠**。
- 场次 `sessions`:科目、考点、机房、起止、容量、`provided_conditions`、状态(active/disabled)。
- 预约 `appointments`:一名考生的一门科目,含**获准考点列表** `allowed_sites`(可多站点,
  决定能否跨点改签)、`required_conditions`、当前场次与状态机:
  `valid(有效) → issuing(新预约待考点受理) → valid`;收回为 `reclaimed`;检录为 `checked_in`;
  收回时原考点不可达/结果不明为 `pending_verification(待核实)`。考点本地另有 `revoked` 墓碑。

## 规则与实现对照

**开批 `POST /batches`**(带 `request_id`):录入站点/机房/科目/考生、场次与预约,
校验科目-场次-获准考点-条件一致后,把预约按实际所在考点经 outbox 下发
(事件号幂等、站内连续 `sseq` 防乱序)。同 `request_id` 重送取回原结果;重复 `batch_id` → 409。

**检录 `POST /checkins`(考点)**:只认本站**当前有效**预约号;场次已停用或预约非 valid 拒绝。
同一考生同一科目由唯一索引保证只实际检录一次;同 `request_id` 重放、或重复提交同一预约,
都返回**原凭据**。回执写入本地 `checkin_queue`,断网时持久排队,恢复后幂等补推教务。

**停用 `POST /deactivations`(教务,带 `request_id`)**:
1. 与该机房停用窗口**实际重叠**的 active 场次全部停用,下发 `session_disable` 墓碑;
   考点收到即停止这些场次的新检录,但已完成检录与原场次照常可查。
2. 受影响且未检录的预约向原考点发**原子收回** `POST /admin/reclaim`:
   单条 `BEGIN IMMEDIATE` 事务裁决检录与收回,先到者生效——已检录则收回 409 并回传凭据
   (成功检录永不被改签覆盖),未检录则置 `revoked`(旧号不可复活)。
   原考点不可达/结果不明 → 预约 `pending_verification`,对考生显示**待核实**。
3. 对已收回预约跑最优改签 `exam_common.solve_reassignment`,硬约束为容量、科目、获准考点、
   所需条件,以及该考生其他预约(含同一人多门科目同时改签)的时间要求:
   - 同考点:前一场结束即可接下一场;跨考点:较早场 `end + 最短转场 <= 较晚场 start`;
   - 目标:最大化改签数;平手时预约按(考号, 科目编号)排序,取场次编号序列**字典序最小**
     的一组,未排上(`None`,视为大于一切场次编号)显示**待安排**。
4. 新预约用**新预约号**(旧号不复活),先在教务侧 `issuing`,经 outbox 到目标考点受理成功后
   才转 `valid`,考生此时才看到"已改签";此前为"改签待下发"。

**断网与续办**:断网期停用只能把不可达收回置待核实;恢复后后台线程(也可同号重送/查询触发)
重试原子收回收敛,再把全局待安排池重跑改签并补发事件。同一停用申请以同一 `request_id`
续办,`GET /deactivations/{id}`、`GET /requests/{id}` 取回原办理结果,不重复办理。
其他机房/站点的检录不受影响。

## 主要接口

教务 `EXAM_ADMIN_PORT`:
- `POST /batches` 开批;`GET /batches/{id}`、`GET /batches/{id}/progress`(改签进度)
- `POST /deactivations` 停用并办理改签;`GET /deactivations/{id}` 续办/明细
- `GET /candidates/{no}` 考生当前安排(含中文 `display_status`)
- `POST|GET /sync/{station_id}` 考点拉取全量快照;`POST /stations/{id}/checkins` 检录回执
- `GET /requests/{rid}` 请求号办理结果;`GET /health`

考点 `EXAM_STATION_PORT`:
- `POST /checkins` 检录(幂等返凭据);`GET /checkins` 已检录;`GET /checkins/{credential_id}`
- `GET /roster` 本站可检录名单;`GET /appointments`、`GET /sessions`
- `POST /admin/events` 接收教务事件;`POST /admin/reclaim` 教务原子收回
- `POST /sync` 主动拉教务快照对账;`GET /health`

## 取舍

- 写事务在教务侧用进程锁 + `BEGIN IMMEDIATE` 串行化(SQLite 单写者),配合考点侧原子收回,
  保证"检录与改签并发、回执丢失、服务重启"下不会凭新旧预约重复入场、成功检录不被覆盖。
- 求解器为两阶段 DFS(先求最大可排数,再按字典序逐位构造),带剩余上界剪枝;
  规模面向联考单批量级。`test_exam_solver.py` 锁定其规则。
- 考点权威数据以本地已下发事件 + 教务全量快照(版本号 upsert、`revoked` 墓碑不被覆盖)为准,
  断网时完全离线可用,恢复后对账收敛。
