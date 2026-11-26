# Kubernetes 备份恢复服务（控制器 / 子资源归主、幂等重试、冲突隔离）

把一份 Kubernetes 备份里的控制器（属主）和它们的子资源恢复到“新集群”。
服务用 **FastAPI** 接收同一命名空间的对象 JSON，按属主关系拓扑恢复：
先拿到属主在目标集群的**新 UID**，再创建子资源并把 `ownerReferences.uid`
改写成新 UID。

内置一个**持久化的本地模拟目标集群**：创建对象时签发新 UID，可注入
“创建已落库、回执丢失”故障。所有工单、对象状态、新 UID 和模拟目标数据都在
SQLite（Compose 中为挂载卷 `/data/restore.db`），**重启不丢、可继续恢复**。

---

## 1. 快速开始

### Docker Compose（推荐）

```bash
docker compose up --build
```

打开 **http://localhost:8000/docs** ，所有接口都能在 Swagger UI 里直接
“Try it out”提交和查询。健康检查：<http://localhost:8000/healthz>。

### 本地 Python（无 Docker 时）

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
# 另一个终端：
python scripts/e2e_check.py        # 真机 uvicorn + 重启 + 全链路断言
python -m pytest tests/ -q        # 18 个单元/接口测试
```

数据库路径由 `RESTORE_DB_PATH` 控制，默认 `./data/restore.db`，
Compose 固定为 `/data/restore.db`（命名卷 `restore-data`）。

---

## 2. 在 `/docs` 里三分钟验证两个重点

页面：`POST /api/restore-jobs` → Try it out，请求体下拉框自带三个示例。

### A. 丢回执 → 重试原单认回对象

1. 选择示例 **`lost-receipt-demo`**（单号 `restore-demo-0001`，其中对
   `ReplicaSet/web-7d9f6b8c5` 注入一次“丢回执”），Execute。
   - 工单状态 `incomplete`；
   - ReplicaSet = `receipt_lost`（目标其实已创建，UID 已签发但调用方没收到）；
   - Pod = `waiting_owner`（属主 UID 未确认，绝不提前创建）；
   - Deployment、ConfigMap 等独立分支 = `created`。
2. 调用 **`POST /api/restore-jobs/restore-demo-0001/retry`**。
   - ReplicaSet 变成 **`adopted`** 并补回真实新 UID，`attempts` 仍为 `1`
     （只创建过一次，重试没有重复创建）；
   - Pod 随后 `created`，其 `ownerReferences[0].uid` 等于 ReplicaSet 的新 UID。
3. `GET /api/restore-jobs/restore-demo-0001` 按单号查每个对象的状态/新 UID；
   `GET /api/target/objects?namespace=shop` 查看目标侧完整对象和改写结果。

等价 curl（仓库自带示例文件）：

```bash
curl -s -X POST localhost:8000/api/restore-jobs \
  -H 'Content-Type: application/json' \
  --data @examples/restore-request-demo.json | python -m json.tool

curl -s -X POST localhost:8000/api/restore-jobs/restore-demo-0001/retry \
  | python -m json.tool
```

### B. 同类同名“来自别处” → 冲突并跳过该对象及其后代

1. `POST /api/target/objects`，用示例 **foreign**（或
   `examples/foreign-object.json`）种入一个外来的
   `ConfigMap/shared-config`（UID `foreign-fixed-uid`）。
2. `POST /api/restore-jobs` 选择 **`collision-demo`**
   （单号 `restore-collision-0001`：`shared-config → shared-child`，
   外加独立的 `independent-config`）。
   - `shared-config` = **`conflict`**，信息含目标侧现有 UID/来源；
   - `shared-child` = **`skipped_conflict`**（后代整棵跳过，不落目标）；
   - `independent-config` = `created`，独立分支照常恢复；
   - 工单状态 `completed_with_conflicts`。

```bash
curl -s -X POST localhost:8000/api/target/objects \
  -H 'Content-Type: application/json' --data @examples/foreign-object.json
curl -s -X POST localhost:8000/api/restore-jobs \
  -H 'Content-Type: application/json' --data @examples/collision-request.json
```

---

## 3. HTTP 接口

| 方法 & 路径 | 作用 |
| --- | --- |
| `POST /api/restore-jobs` | 提交恢复单（可自带 `job_id`；**对象与故障规则全部登记完才可查/可执行**；同单同体并发/重放拿到同一张完整单并等同重试，异重体 409；登记中断或旧版残单可用原号重交补齐） |
| `GET /api/restore-jobs` | 单号列表 + 状态计数（未登记完成的单不显示） |
| `GET /api/restore-jobs/{job_id}` | **按单号查各对象状态、属主键、新 UID、尝试次数、说明**（登记中返回 404） |
| `POST /api/restore-jobs/{job_id}/retry` | 重试/继续原单（幂等对账；登记未完成返回 409，需用原请求重交补齐） |
| `POST /api/restore` | 宽松入口：单个 K8s 对象 / 对象数组 / `v1/List` / 标准信封 |
| `GET /api/target/objects?namespace=` | 查看模拟目标中的对象（含完整 manifest、新 UID、来源标记） |
| `POST /api/target/objects` | 向模拟目标种入“外来对象”，用于撞名实验 |
| `GET /healthz`、`/docs`、`/redoc` | 健康检查与文档 |

提交信封：

```json
{
  "job_id": "可空，空则生成 restore-xxxxxxxxxxxx",
  "namespace": "shop",
  "auto_run": true,
  "objects": [ { "apiVersion": "...", "kind": "...", "metadata": { ... } } ],
  "faults": [ { "object_key": "ReplicaSet/web-rs", "lose_receipt_times": 1 } ]
}
```

也支持直接把 `examples/backup-list.json` 这样的 `v1/List` POST 到 `/api/restore`。

---

## 4. 实现说明

### 代码结构

```
app/
  main.py      # FastAPI 应用工厂、路由、启动时恢复 stale running 工单
  schemas.py   # Pydantic 模型 + /docs 内置示例
  service.py   # 开工单、请求哈希、视图组装
  restore.py   # 校验（多属主/环/命名空间/重名）、拓扑排序、恢复状态机
  target.py    # 模拟新集群：唯一约束、新 UID、丢回执故障
  db.py        # SQLite 表与事务（jobs / objects / target_objects / fault_rules）
  kube.py      # manifest 清洗、来源注解、ownerReference 改写
  config.py    # 状态常量与 DB 路径
scripts/e2e_check.py   # 真 uvicorn 进程 + SIGTERM/重启 的端到端断言
tests/                 # 18 个 pytest + FastAPI TestClient 用例
examples/              # 可直接 @file 提交的 JSON
Dockerfile docker-compose.yml
```

### 校验与顺序

- 所有对象必须能归到唯一一个命名空间（信封 `namespace` 或每个对象的
  `metadata.namespace`，不一致直接 400）。
- 包内属主通过 `ownerReferences[].uid` 匹配备份里的 `metadata.uid`，
  UID 缺失/对不上时退化为 `kind/name` 匹配；**每个对象最多 1 个包内属主**，
  多个返回 400。
- DFS 三色标记做**有环检测**，有环 400 并给出环路径。
- Kahn 拓扑（以输入顺序为稳定次序）保证属主先于后代处理。

### “保留配置 + 更新 ownerReferences”

创建体是原对象的深拷贝：保留 `spec/data/labels/annotations/type/...`，
仅删除源集群下发的 `metadata.uid / resourceVersion / generation /
creationTimestamp / managedFields / selfLink / ...`，然后：

- 写入本单来源注解（幂等认回的依据）：
  - `restore.example.io/job-id = <单号>`
  - `restore.example.io/object-key = Kind/name`
  - `restore.example.io/source-uid = <备份原 UID>`
- 把指向包内属主的 `ownerReferences[].uid` 改成属主在目标的新 UID；
  `name/apiVersion/controller/blockOwnerDeletion` 保持不变。
  包外 ownerReference 原样保留。

### 丢回执后的认回（幂等核心）

模拟目标的 create 顺序是：**唯一性检查 → 签发新 UID → 写 SQLite 并提交 →
（如命中故障）抛出 `ReceiptLost`**。异常刻意不携带 UID，真实模拟“不知道
到底建成没有”。

重试原单时，对每个未确认对象先按 K8s 身份
`(kind, namespace, name)` 查目标：

| 目标中的对象 | 判定 | 处理 |
| --- | --- | --- |
| 不存在 | 未创建 | 构造 manifest 后 create |
| 存在且注解 `job-id/object-key` 与本单一致 | **本单对象** | `adopted`，认回其 UID，不重复 create |
| 存在但无本单来源 / 是别的单号 | **外来对象** | `conflict`，清空待写 UID，整棵后代 `skipped_conflict` |

本地 SQLite 也持久化每个对象的 `status/target_uid/attempts`，所以即使
服务重启，对账逻辑完全一样。目标侧同样持久化在同一个卷里。

### 状态机

对象：`pending →`（无属主或属主已确认）`created`；重试对账可把未知结果
变成 `adopted`。异常分支：`receipt_lost`、`error`（均可重试）、
`waiting_owner`（属主 UID 未确认）、`conflict`、`skipped_conflict`。

工单：`pending | running | incomplete | completed |
completed_with_conflicts`。只要还有 `receipt_lost/error/waiting_owner/
pending` 就判 `incomplete`，提示重试；全部确认后，按是否存在冲突节点判
`completed(_with_conflicts)`。

### 重启与并发

- **登记闸门**：新单先以内部状态 `registering` 建行，再依次写全部对象行与
  丢回执规则，最后才置为 `pending`/执行。`registering` 的单对
  `GET /api/restore-jobs[/{id}]` 不可见（404/不列出），`retry` 返回 409，
  因此任何一轮恢复都不可能只看到半截对象集、更不可能把“只有属主”的单误判
  为 `completed`。
- **同号争用**：每个单号一把可重入进程内锁，把“查重 → 登记/补齐 → 首轮
  恢复”串行化。同号并发同体：恰好一个 `201`，其余 `200`，大家拿到的是同一
  张完整单（对象集合/UID 一致，目标侧不产生重复对象）；内容冲突（规范
  `request_hash` 不一致，或旧版无哈希残单出现请求里没有的已存对象键）
  一律 `409`。
- **登记中断 / 旧版残单**：进程在登记途中被杀，会留下 `registering` 单和
  部分已提交的对象/规则行；启动时只记录告警、**不**自动执行它。用原单号
  重交原请求即可：先按请求拓扑把缺失对象行和缺失故障规则补齐（已存在的
  对象行原样保留——状态、`target_uid`、`attempts` 都不动；已存在的规则只
  upsert `lose_times`，`hit_count` 已用次数保留），随后在同一把锁内继续
  幂等恢复。旧版本“属主先于子资源写入、被并发 retry 提前判完成”的残单
  （常见为只有属主行且状态已是 `completed/running`）同样如此补齐。
- 每次状态推进都立即提交 SQLite；`docker compose restart` / 进程被杀后，
  `GET` 单号仍可查全部已登记状态和 UID，`retry` 继续即可。
- 启动时把遗留在 `running`（对象已登记完整、中断于恢复 pass）的工单当作
  “中断于半程”，用后台线程自动跑一轮幂等对账（e2e 中用“手动把单子置
  running 再重启”验证了自动续跑）。
- 重复点 retry 不会并发执行：锁被登记/恢复线程持有时立即返回 409。

---

## 5. 本次修复与实测结果

### 5.1 问题根因

1. **还在登记就能被重试 / 只恢复属主却显示完成**：旧 `open_job` 一上来就把
   工单以 `running` 提交，随后才逐行插入对象（每行独立 commit），而登记过程
   不持工单锁。并发的 `retry`/启动续跑会在只看得到“属主前缀”时执行
   `_run_job`；该轮 pass 的结束判定只统计**当前查得到的行**，于是属主成功后
   没有未完成对象，工单被置成 `completed`，后插入的子资源行永远等不到下一轮。
2. **重启后重交补不上子资源**：重交同号请求时旧代码只比对
   `request_hash`，一致就直接 `try_run_job`，**从不补插缺失的 objects /
   fault_rules 行**；旧版半写单里根本没有子资源行，拓扑里也就没有它们。
3. **同号并发首单 500**：两个线程都读到“单号不存在”后各自 `INSERT jobs`，
   输家撞 `UNIQUE constraint failed: jobs.job_id`，异常未被转换。

### 5.2 修改内容（`/api/restore-jobs` 与 `/api/restore` 共用 `open_job`，同时生效）

- `app/config.py`：新增内部工单状态 `registering`。
- `app/service.py`：
  - 新单先建 `registering` 行，写完所有对象与故障规则后才翻 `pending`；
    `job_view`/列表隐藏 `registering`（GET 详情 → 404）。
  - 每个单号一把 `RLock`（`restore._job_lock`），覆盖“查重 → 建单/补齐 →
    首轮恢复”；同号提交被线性化，同体收敛、异体 409，`sqlite3.IntegrityError`
    作为多进程兜底。
  - 新增残单修复：同号重交时计算请求计划与已存对象键的差集，**只插入缺失
    行**，随后对全部故障规则做 upsert（保留 `hit_count`），翻状态后再执行
    `try_run_job`——先补齐、后恢复。对旧版 `NULL`/非规范 hash 的残单，以
    “已存对象键必须都在新请求中”做兼容性判定并回填规范 hash。
  - 故障规则入参校验抽成 `resolve_faults`，`/api/restore` 的松散 faults 也
    不会再因类型错误变成 500。
- `app/restore.py`：工单锁改为可重入 `RLock`；`try_run_job`/`_run_job` 遇到
  `registering` 直接拒绝/返回，杜绝半截计划。
- `app/main.py`：`retry` 对 `registering` 单返回 **409** 并提示“用原请求重交
  补齐”；启动时列出 `registering` 单但不自动执行；`/api/restore` 用
  `run_in_threadpool(open_job, …)` 把阻塞式 SQLite/锁/恢复 pass 移出事件循环。
- `app/db.py`：新增 `registering_jobs()`、`set_request_hash()`、
  `list_fault_rules()`（原有 `add_fault_rule` 的 upsert 本就不清 `hit_count`）。
- `tests/test_registration_repair.py`：新增 8 个回归用例（见下）。

**保留项的保证**：修复路径不 UPDATE/DELETE 任何已存在的 `objects` 行，因此
其 `status/target_uid/attempts` 原样保留；目标集群对象只通过既有对账逻辑
“认回（adopt）”，UID 不变、不重复 create；`fault_rules.hit_count` 不重置。

### 5.3 自测与实测

本沙箱**没有 docker CLI / daemon**（也无 root、`newuidmap`、slirp 等 rootless
条件），因此未能字面执行 `docker compose up --build`；`docker-compose.yml`
已通过 YAML 解析核对（构建 `.`、端口 `8000:8000`、`/data/restore.db` 命名卷
均不变），并用与 `Dockerfile` 完全相同的运行时依赖集
（`pip install -r requirements.txt`）+ 镜像启动命令
`uvicorn app.main:app --host 0.0.0.0 --port 8000` 做了等价真机验证。有 Docker
的机器上按第 1 节 `docker compose up --build` 即可，无需为本次修复改
Dockerfile/Compose。

- `python -m pytest tests/ -q`：**27 passed**（原 18 个全部仍通过 + 新增 9 个）。
  新增覆盖：登记对象行期间 GET 404 / retry 409 / 目标侧零写入；故障规则未登
  记完同样不可查/不可执行；8 线程同号同体并发（恰好一个 201、其余 200、人人
  拿到 3 对象完整单）；同号异体并发全部正确 409；登记中途抛错 → 新 app 同库
  “重启” → `registering` 不被启动续跑 → 原号重交补齐并完成；旧版“仅属主行 +
  completed + attempts=9 + 目标 UID + 规则 hit_count=2”残单在规范/NULL 两种
  hash 下均补齐子资源且保留 UID/attempts/hit_count；仅 manifest 注解带来源的
  旧目标行也能认回；残单交异体仍 409 且不动旧行。线程用例连续重复 5 轮无抖动。
- `python scripts/e2e_check.py`（真实启动两次 uvicorn，中间 SIGTERM + 改单为
  `running` 模拟被杀）：**ALL E2E CHECKS PASSED**，丢回执/认回/撞名/重启查询/
  pending 续跑/stale running 自动恢复全绿。
- 另写并跑了一个真机 HTTP 混沌脚本（8 并发同号、同号同体/异体争用、
  2.5s 的 POST×2 + retry + GET 交错 hammer、重启后 `registering` 残单与旧版
  owner-only 残单补齐）：**ALL CHAOS CHECKS PASSED**；hammer 期间从未观察到
  “`completed` 但对象不足 3 个”。
- 随机服务级压测（10 线程 × 每线程 60 轮提交/重试 6 个单号）：无
  partial-completed 违例，每单恰 2 行、目标对象数与各单前缀一一对应。
- 在 `localhost:8000/docs` 同源接口上用仓库示例手工走查：
  `restore-demo-0001` 首交 `incomplete`（RS `receipt_lost`、Pod
  `waiting_owner`）→ retry `completed`（RS `adopted` 且 `attempts=1`，Pod
  ownerRef 指向新 RS UID）→ GET 查单/列表正确；同号异体 `409`、同体回放
  `200`；`/api/restore` 吃 `v1/List`；collision 示例计数
  `{conflict:1, skipped_conflict:1, created:1}`。`/docs` 返回 200。

## 6. 余项与已知边界

1. **未在本沙箱实跑 Docker Compose**：无 docker 可执行文件/守护进程/rootless
   依赖；已用同一套锁定依赖、同一条 uvicorn 命令和同一个 SQLite 卷语义完成
   真机 HTTP + SIGTERM 重启验证，并校验了 Compose YAML。首次在有 Docker 的
   机器上 `docker compose up --build` 即会联网装锁定版本依赖。
2. **登记闸门是单副本/单进程内保证**：同号争用锁是进程内 `RLock`，SQLite 连接
   也是单连接；Compose 维持 1 worker/副本。多副本水平扩展需换 Postgres/etcd
   并加工单号唯一约束 + 工单租约（`jobs.job_id PRIMARY KEY` 与
   `(job_id,object_key)` 主键已经能在 DB 层兜底重复行）。
3. **登记中断后不自动补登记**：缺失对象的 manifest 无法从库中重建，因此启动
   只告警，必须由客户端用原请求、原单号重交（需求指定的恢复方式）；`running`
   状态（登记完整、恢复途中被杀）仍会启动自动续跑。
4. **目标是本地模拟器**，不是真正的 Kubernetes。接真集群时新增一个
   `KubeTarget`（create/get，正确处理 409 与 timeout/unknown 两类错误）即可，
   编排与状态机不用改；“丢回执”对应真实的超时/连接重置后对账。
5. **命名空间范围**：按需求只处理同一命名空间对象；`Namespace`、CRD、
   ClusterRole 等集群级资源没有做作用域特判。
6. **配置保留策略偏宽**：当前除服务端元数据外原样保留（含 `status`、
   `spec` 中可能不可变/依赖环境的字段）。生产恢复工具通常还要处理
   `status` 子资源、不可变字段清洗、StorageClass/PV 重绑定、webhook/
   CRD/接受顺序、镜像与密钥等。
7. **无鉴权/TLS**，CORS `*`，仅适合内网演示；故障注入接口也未加保护。
8. 故障规则按单号持久化计数（`lose_receipt_times`），目前只能在提交时声明，
   尚未提供运行时修改/全局 chaos 开关接口。
