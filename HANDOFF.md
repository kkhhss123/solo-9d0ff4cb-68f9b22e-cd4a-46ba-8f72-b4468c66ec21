# 交接说明：夜间对账文件交付演练

本文件记录实现要点、实测证据与遗留项。代码入口见 `README.md`。

## 1. 实现

### 1.1 组件

| 组件 | 文件 | 作用 |
| --- | --- | --- |
| 状态机 / 发布器 | `app/state.py` | 内存运行表，线程安全；attempt/upload/producer 三类 token；原子发布、失败隔离、租约接管 |
| Flask 控制面 | `app/__init__.py` | 控制台页面、运行 API、worker HTTP API（含心跳）、下载路由 |
| 容器逻辑 | `app/workers.py` | 主容器/边车逻辑；`ApiClient`（compose）与 `StoreClient`（单进程/测试）；心跳续租、崩溃模拟 |
| 单进程编排 | `app/orchestrator.py` | `flask run`/pytest 时把同两份 worker 逻辑跑成线程 |
| worker 入口 | `app/worker_main.py` | compose 中 `producer`/`sidecar` 服务入口 |
| 样例文件 | `app/sample.py` | 由 `(run_id, attempt, lines)` 确定性生成 CSV |
| 编排 | `Dockerfile`、`docker-compose.yml` | control + producer + sidecar 三服务，共享 `drill-data` 卷；`DRILL_PRODUCER_LEASE_S` 可调 |
| 测试 | `tests/test_drill.py` | 28 项，端到端 + 状态机 + 并发 + 接管 |
| 交错演练 | `scripts/interleave_drill.py` | 迟到上传 / 重传 / 重跑随机交错 |
| 接管演练 | `scripts/takeover_drill.py` | 失联接管 / 迟到回报 / 慢任务心跳 + 随机交错 |

### 1.2 状态转换

```
producing ──upload done, main running──► awaiting_main ──main exit 0──► published
    │                                        │
    └──main exit 0, upload pending──► produced ──upload done──► published
    │
    ├──upload in flight────────────────► uploading ──fail──► retrying ──retry──► published
    │                                                    └──(retry 仍失败)──► retrying
    └──main exit != 0 / exit 0 无文件────► main_failed ──rerun──► producing(attempt+1)
```

* 只有 `published` 同时具备「本轮 main exit 0」与「本轮上传已校验完整」，也只有它渲染下载链接。
* `main_failed` 是终态：失败轮不发布，只有 `rerun` 能开启新一轮。

### 1.3 迟到结果隔离（需求核心）

* 每次 attempt 生成 `attempt_token`，每次上传生成 `upload_token`。
* `complete_upload` 顺序判断：**attempt 是否仍为当前轮** → 运行是否已终态 → upload token 是否仍为当前。
  旧轮结果返回 `accepted=false / stale attempt`，绝不改状态与文件。
* 发布目录 `published/<run>/attempt-<n>/` 按 attempt 分目录，旧轮迟到上传即使绕过 token（例如人为调用）也不会覆盖新轮文件。
* 主容器失败时 `_fail_attempt` 立刻：置 `main_failed` → 清 upload token → 把 attempt 目录移入 `rejected/` → 删除 `uploads/` 暂存；随后到达的上传结果全部被丢弃。
* 生产者/上传者都有租约（producer 180s、upload 120s），worker 崩溃不会把运行永久卡住；租约过期后旧 token 自动失效。

### 1.4 主容器失联接管（本轮新增）

问题：主容器**已登记对账文件、尚未上报退出**就崩溃时，旧实现的租约回收对 `file_ready=True`
直接豁免，运行永远卡在 `producing`/`awaiting_main`，替补主容器永远领不到任务。

方案：

* **producer_token**：每次派发主容器任务都签发新的持有者 token（attempt_token 不变——同一轮，
  所以边车已传完的副本与在途上传的 upload_token 全部继续有效）。exit/produced/heartbeat 必须
  回显；被替换持有者的迟到回报一律 `stale producer` / `superseded producer` 拒绝并记
  `exit-ignored` 事件。三类校验的顺序统一为 attempt → producer → 终态，保证迟到回报的归类精确。
* **心跳续租**：持有者等待退出期间按控制面下发的 `heartbeat_interval`（= 租约/3）调用
  `POST /api/jobs/<id>/heartbeat` 续租；慢任务（`main_delay` 超过一个租期）只要正常联络就不会
  被回收。心跳被拒即知自己已被替换，安静放弃，不再上报退出。
* **接管复用**：租约到期后（`DRILL_PRODUCER_LEASE_S`，默认 180s、compose 演示 15s）健康主容器
  领到 `resume=true` 的同一 attempt：**不重写**已登记的源文件（在途上传可能正在读它），直接
  执行原计划的退出步骤（`main_delay` + `main_exit_code`）。退出失败照常进入 `main_failed`
  可重跑；退出成功且上传完整才发布。运行卡片显示「主容器接管 N 次」。
* **崩溃旋钮**：网页新增「模拟主容器崩溃」开关（plan `main_crash_after_produce`）：主容器登记
  文件后不再心跳、不再回报，用于确定性地演练接管。接管者走 resume 路径不经过该旋钮，天然只崩一次。

### 1.5 文件校验链

生成（sha256 上报）→ 控制面回读共享卷核对 → 边车复制后回读核对 → 控制面发布前再核对。
任一步不符即上传失败，不会发布。下载地址含一次性 token，未发布/轮次过期一律 404。

## 2. 实测

环境限制：本机 **无 Docker/containerd、无 root、user namespace 被禁用**，无法真正 `docker compose up`。
因此采用与 compose **同构**的方式实测：gunicorn 单进程多线程控制面 + 两个独立 `worker_main` 进程，
通过 HTTP 领任务、共享同一数据目录；另用单进程 `flask run` 验证线程模式；并用真实回归测试覆盖状态机。

### 2.1 自动化测试

```
$ .venv/bin/python -m pytest tests -q
28 passed in 6.26s
```

覆盖（含本轮新增）：
- 主容器先退出→边车上传→发布，且下载内容 sha256 与生成一致（行数、Content-Type 校验）；
- 边车先传完→停在 `awaiting_main`、不可下载→主容器退出 0 后才发布；
- 上传失败→`retrying`、不可下载→`retry-upload` 重传**原文件**（published_sha256 等于 produced_sha256，attempt 仍为 1）；
- 主容器失败→`main_failed`、不可下载、可立即重跑→attempt 2 发布，history 记录 attempt 1；
- 失败轮次文件进入 `rejected/`、原字节不变；暂存被删除；
- 旧轮迟到上传在重跑后到达→`stale attempt`，不改状态/文件；重放同一结果仍被拒；
- 上传 token 被新上传接管后，旧结果 `stale upload`；
- 先上传后主容器失败→不会发布；
- 篡改暂存文件→校验失败→`retrying`；
- 并发 8 个 claim 只有一个拿到上传任务；6 个并发上传结果只有一个 `accepted`，`published` 事件仅 1 条；
- worker 接口缺少 token 一律 401；HTTP worker 客户端完整往返（produced/heartbeat/exit/upload）；
- **登记后失联→租约到期→接管复用文件→按计划退出→发布**，attempt 仍为 1、sha 不变；
- **已传完的上传与在途上传在接管后照常有效/完成**；
- **被替换持有者的迟到 exit/produced/heartbeat 全部 `stale producer`/`superseded producer`**；
- **心跳保活**：慢任务横跨多个租期不被接管，停止心跳后才被回收；
- **接管后按计划退出码失败**→`main_failed`→可重跑；登记前崩溃→下任重新生成（非接管）；
- 端到端（网页同款 API + 真实 worker 线程）：崩溃旋钮→接管→发布→下载 sha 一致；
  `main_delay` 超过租期→`producer_takeovers=0` 正常发布。

### 2.2 交错演练

```
$ for s in 1 2 3 4 5 6 7 11 42 99 123 2024; do \
    .venv/bin/python -m scripts.interleave_drill --seed $s >/dev/null || echo FAIL; done
（12 个种子全部通过）

$ for s in $(seq 1 16) 42 99 123 2024; do \
    .venv/bin/python -m scripts.takeover_drill --seed $s >/dev/null || echo FAIL; done
（20 个种子全部通过）
```

`interleave_drill` 固定剧情：attempt 1 主容器失败且上传结果被扣留 → 立即重跑 → 旧结果迟到被拒 →
attempt 2 首次上传注入失败 → 重传原文件 → 成功发布 → 同一结果重放被拒 → 跨运行下载 token 无效 →
30 步随机交错后断言：若已发布，则 published 文件 sha256 与磁盘一致且 main exit 为 0。

`takeover_drill`（本轮新增）五个场景：① 登记后失联、边车已传完 → 接管复用文件 → 按计划退出 →
发布且 sha 与登记一致；② 被替换持有者的迟到 exit/heartbeat 被拒、当前持有者退出不受影响、
zombie 重放仍被拒；③ 在途上传横跨接管照常完成；④ 慢任务心跳横跨 4 个租期不被接管、
静默后才被回收；⑤ 40 步随机交错（produce/heartbeat/expire/claim/exit/upload）后断言不变式。

### 2.3 compose 同构实跑（HTTP，两个独立进程）

控制面 `gunicorn --workers 1 --threads 8 app.wsgi:app`，producer/sidecar 各自 `python -m app.worker_main`。

| 场景 | 实测结果 |
| --- | --- |
| A 主先退、后上传 | `published`，下载 HTTP 200、字节数一致、sha match: yes |
| B 边车先传完 | 中途 `awaiting_main`（`uploaded=true, downloadable=false`）→ 主退出后 `published` |
| C 上传失败后重传 | `retrying`（可重传、不可下载）→ 重传后 `published`，`retry shipped original: yes` |
| D 主容器失败后重跑 | `main_failed`（可重跑、无 published）→ attempt 2 `published`，history 收录 attempt 1 |
| E 失败轮下载 | 404 |
| F 边车先传完但主容器失败 | 最终 `main_failed`，rejected 目录有该轮文件、staging 被删、该轮 `published` 事件数 0 |
| G 上传在途时主容器失败并重跑 | 中途 `uploading` → `main_failed` → 重跑 → attempt 2 `published`；旧上传迟到后 `upload-ignored`，published sha 不变 |
| H 连续失败 3 次后成功 | attempt 5 `published`，history 为 [1,2,3,4] |

本轮（失联接管）以同构方式复测，控制面 `DRILL_PRODUCER_LEASE_S=6`，全部通过网页同款 API 启动样例：

| 场景 | 实测结果 |
| --- | --- |
| I 登记后崩溃（网页崩溃旋钮，sidecar_first） | 登记+上传完成 → 主容器失联 → 6s 租约到期 → `producer-takeover` → 复用文件退出 0 → `published`；attempt 仍为 1，`takeovers=1`；下载 HTTP 200、20681 字节、sha256 与登记一致 |
| J 慢任务（main_delay=15s > 租约 6s） | 全程 `takeovers=0`、无 `producer-lease-expired` 事件；15s 后正常退出并 `published` |
| K 迟到回报（curl 扮演僵尸主容器） | 手动 claim+登记后失联 → 健康 producer 接管 → `published`；旧 `producer_token` 迟到 exit → 409 `stale producer`（记 `exit-ignored`）、迟到心跳 → 409 `superseded producer`；运行状态与下载不受影响，下载 sha 与登记文件一致 |

场景 I 事件时间线（实跑截取）：

```
18:21:41 submitted / producer-dispatched / produced / upload-done (awaiting_main)
18:21:41 [producer] SIMULATED CRASH after registering the file
18:21:47 producer-lease-expired - silent for more than 6s; registered file kept for the takeover
18:21:47 producer-takeover - reusing the registered file and continuing the planned exit step
18:21:47 main-exit 0 → published (sha256 与登记一致)
```

磁盘布局实测（截取）：

```
published/97b62b9f0783/attempt-2/reconciliation.csv
rejected/97b62b9f0783/attempt-1/reconciliation.csv
runs/97b62b9f0783/attempt-2/reconciliation.csv
uploads/97b62b9f0783/attempt-2/reconciliation.csv
```

失败轮只有 `rejected/`，没有 `published/`，与新轮 attempt 目录互不覆盖。

另外验证了单进程 `flask run`（`DRILL_SCHEDULER=1`）：边车先传完时 `awaiting_main/uploaded=true/downloadable=false`，
主退出后转 `published`，与 compose 同构路径行为一致。

### 2.4 实测中发现并修复的问题

1. HTTP `claim-upload` 漏发 `upload_delay`，导致 compose 路径下「慢边车」旋钮失效（单进程路径正常）。
   改为控制面与 `StoreClient` 共用 `upload_job_to_dict`，并补测 HTTP 往返。
2. 旧轮结果到达时先命中「已终态」再判 attempt，归类为 `run already terminal`；调整判断顺序，
   现在准确报 `stale attempt`（并补重放断言）。
3. producer 进程崩溃会让运行永久停在 `producing`；补 producer 租约回收。
4. 边车崩溃后上传永久卡在 `uploading`；补上传租约，到期记失败并允许重新领取。
5. （本轮）旧租约回收对 `file_ready=True` 整体豁免，导致「登记后、报退出前」崩溃时运行永久卡住；
   改为全生命周期租约 + 心跳续租 + 接管复用（见 1.4）。
6. （本轮）接管后 exit 0 没清持有者状态，published 之后还会多记一条无意义的 `producer-lease-expired`；
   现在 exit 被接受即释放租约。
7. （本轮）迟到退出回报在 run 已 published 时被笼统归为 `run already failed`；三类 worker 回报的
   校验顺序统一为 attempt → producer → 终态，迟到回报精确归类 `stale producer`。

## 3. 余项 / 未做

1. **未在真实 Docker 上执行 `docker compose up`**（本机无容器运行时）。`Dockerfile`/`docker-compose.yml`
   已按 compose 规范编写并做了 YAML 结构校验，接管场景用 compose 同构方式（gunicorn + 两个独立
   worker 进程）实测；首次在有 Docker 的机器上启动时需确认 `depends_on: condition: service_healthy`
   与卷权限（镜像内 `drill` 用户 UID 10001）。
2. **状态仅在内存**：控制面重启后运行记录丢失（磁盘文件仍在），重启中完成接管不会产生重复发布
   （文件按 attempt 分目录、发布幂等），但运行列表会清空。演练够用；若要跨重启恢复需引入状态持久化。
   因此 `control` 必须单进程多线程，不能横向扩副本。
3. **租约回收是惰性的**：只在有人 `claim-main` 时才检查过期，没有后台定时器。最后一个 worker 也
   消失时，过期任务要等下一个 claim 才被回收（演示与单控制面场景下无实际影响）。
4. **接管复用的是「已登记」的快照**：若主容器在登记后又原地改写了源文件（本演练的确定性生成器
   不会），接管者不会察觉；真实场景需要对象存储版本号或二次校验。
5. **无鉴权/CSRF**：控制台与运行 API 面向本地演练，未做登录与 CSRF；worker 接口仅用共享 token。
6. **模拟而非真实 Kubernetes**：未使用 Job/Pod/emptyDir 资源，未接集群 controller；边车通过共享卷
   模拟 emptyDir，「崩溃」由旋钮模拟（等价于容器失联，非真杀进程；真杀 producer 容器路径相同：
   `restart: unless-stopped` 拉起后重新 claim）。
7. **文件大小/分片**：上传是内存外的流式复制，但单文件元数据在全量 sha256 时需完整读一遍；
   超大文件（数十 GB）还需要分片与断点续传。
8. **清理策略**：`published/`、`rejected/`、`uploads/` 不会自动清理，长期运行需加保留策略。
