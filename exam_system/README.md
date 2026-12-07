# 学校联合考试扫描阅卷后端

两个**各自独立启停、各持数据库**的 Python + SQLite HTTP 服务(仅标准库,无第三方依赖):

| 服务 | 文件 | 默认端口 | 数据库 |
|---|---|---|---|
| 编目 | `catalog_service.py` | 8001 (`CATALOG_PORT`) | `CATALOG_DB`(默认 `./catalog.db`) |
| 阅卷 | `grading_service.py` | 8002 (`GRADING_PORT`) | `GRADING_DB`(默认 `./grading.db`) |

编目 → 阅卷为单向事件流(编目 outbox → 阅卷 inbox,带回执);阅卷不回传任何信息。
不处理图片:扫描页在阅卷侧只体现为"获准图像代理标记"(`pxy-...`)。

## 快速开始

```bash
cd exam_system
python3 demo_three_schools.py        # 自动起停两个服务,跑通三校样例全流程(含断言)

# 真实接口重放:另起一套空库服务后
CATALOG_DB=/tmp/c.db GRADING_URL=http://127.0.0.1:8002 python3 catalog_service.py &
GRADING_DB=/tmp/g.db python3 grading_service.py &
python3 replay_client.py replay_log.jsonl   # 重放 demo 记录的 99 条真实调用
```

## 规则实现对照

**编目侧**
- 扫描接收 `POST /scans`:携带不透明扫描号、封条组、封条、正反面、页序候选、考生学校;
  `equal_to`/`entity_id` 表明相等扫描 → 同一实体,不新建。归卷只按实体进行,
  一份实体页无论几份相等扫描都只用一次;监考更正(`POST /corrections`)改归属后亦然。
- 归卷推断 `POST /infer`:对一个封条组回溯枚举全部合法归卷,约束为
  版式(页序候选 ⊆ 印版槽位)、封条(同封条必同答卷)、实体排他(实体至多一次、槽位至多一实体)。
- 发卷规则:某题组的全部必需页在**所有**合法归卷中都落在同一答卷、同一题组、同一页序
  (且必需实体集一致)才发卷,生成临时码;否则暂不发。无解时贪心求极大可满足封条子集,
  其余封条隔离(`quarantined`),未隔离封条照常发卷;更正可解除隔离。
- 重试发卷 `POST /reissue`:重发同一临时码事件,阅卷侧幂等,指派不变。
- 补证 `POST /entity_merge`:两实体并为同一实体页;受影响临时码重算实体题组键,
  键迁移发 rekey、键相撞发 merge 事件。
- 事件一律先入 outbox,后台线程按序投递;回执延迟/丢失自动重试,
  阅卷侧按事件号幂等去重(至多一次生效)。重启后 outbox 状态不丢。

**阅卷侧**
- 匿名:阅卷接口(`GET /teacher/{id}/tasks`、`POST /open`)只返回临时码、题组名、
  图像代理标记;原始扫描号、页序候选、考生学校从不进入阅卷库
  (回避学校集合仅以内部字段保存用于指派校验,不外显;实体题组键以散列传输)。
- 指派 `POST /assign`:每组恰好两名老师,均不与考生同校、彼此不同校;
  已存在指派则原样返回(**只能取同一指派**)。取消指派 `POST /assignments/cancel`
  不影响已阅事实。
- 已阅事实 `POST /open`:实际打开即按(实体题组, 阅卷人)落库,取消指派、
  补证归并、双侧重启后均保留;评分前必须先开卷。
- 归并:收到 merge 事件后按实体题组归并已阅事实(打开次数合并、首开时间取早)与分数;
  同一阅卷人在归并后的实体题组上有两份有效分 → 全部转 `needs_review`,
  经 `POST /review` 人工复核定为一份才可采用,**永不计作两份**。
- 汇总 `GET /results`:每题组至少两份有效分(每人至多一份)后取平均;
  按答卷汇总总分,任一题组缺有效分则该答卷**待评**。

## 主要接口

编目:`POST /templates` `/seal_groups` `/scans` `/corrections` `/entity_merge`
`/infer` `/reissue` `/flush`,`GET /status` `/receipts` `/health`

阅卷:`POST /inbox` `/teachers` `/assign` `/assignments/cancel` `/open` `/score`
`/review`,`GET /teacher/{id}/tasks` `/results` `/read_facts` `/admin/state` `/health`,
`POST /admin/set_delay`(回执延迟测试钩子)

## 三校样例(demo_three_schools.py)

一中/二中/三中三所学校,13 个阶段:相等扫描同实体 → 归卷推断发卷 → 指派约束拒绝
→ 匿名视图检查 → 开卷评分 → 回执延迟重试不重复 → 取消指派保留已阅/重试同一指派 →
封条无解隔离与解除 → 双侧重启状态保持 → 补证归并转人工复核 → 复核定为一份 →
汇总与缺项待评。最终:一中答卷 267.0、二中答卷 258.5、SG3 答卷待评。

## 说明与取舍

- 合法归卷枚举上限 500(`SOL_CAP`),超限保守不发卷;答卷编号按字典序规范化消除对称解。
- 汇总时"两份有效分"实现为:至少两名不同阅卷人各一份有效分后取平均;
  同一人对同一实体题组的有效分恒不超过一份(复核机制保证)。
- 实体号/临时码/分数号由业务键确定派生(SHA1 截断),使接口重放可复现同一流程。
