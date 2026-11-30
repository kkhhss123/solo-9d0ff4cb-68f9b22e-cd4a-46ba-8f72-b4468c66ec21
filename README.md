# 夜间对账文件交付演练（Kubernetes Job 本地版）

用 Flask + Docker Compose 在本地复刻一个夜间对账 Job 的交付流程：主容器生成对账文件，
边车把文件上传到本地目录，值班员只有在**同一次运行的主容器成功退出、且文件完整上传**
之后才能看到成功并下载。

## 一、交付规则（需求 → 实现）

| 需求 | 实现 |
| --- | --- |
| 样例主容器生成对账文件 | `producer` 服务按 `(run_id, attempt, lines)` 确定性生成 CSV，原子写入共享卷 |
| 边车实际上传到本地目录 | `sidecar` 服务把文件流式复制到 `data/uploads/<run>/attempt-<n>/`，复制后回读校验 SHA-256 + 字节数 |
| 网页可启动样例 | `POST /api/runs`，控制台表单可选文件名、行数、先后顺序、延迟、退出码、上传失败、主容器崩溃 |
| 可安排主容器退出与上传完成的先后 | `order=main_first` 或 `sidecar_first`；另有 `main_delay` / `upload_delay` 微调 |
| 可模拟上传失败 | `upload_fail_once`，边车首次上传直接报失败并进入 `retrying` |
| 主容器成功 + 上传完整才成功并开放下载 | 状态机只有 `PUBLISHED` 同时满足两者；下载路由按一次性 token 校验，未发布一律 404 |
| 主容器登记文件后崩溃，健康主容器接管 | 主容器持约需心跳续租；失联超过租期后回收任务，健康主容器按 `resume` 任务**复用本轮已登记文件**，只执行原计划的退出步骤；已传完/在途上传不受影响 |
| 接管后忽略原主容器迟到的退出回报 | 每次派发签发 `producer_token`，退出/心跳/登记必须回显；被替换持有者的回报一律 `stale producer` 拒绝 |
| 慢任务不被误接管 | 主容器等待退出期间按 `heartbeat_interval` 续租；只要正常联络，超过一个租期也继续持有任务 |
| 主容器成功但上传失败时可直接重传原文件 | `POST /api/runs/<id>/retry-upload`：只重新领取同一 attempt 的上传任务，源文件仍是原文件（校验值不变） |
| 主容器失败立即可重跑 | 失败即进入 `main_failed`，`can_rerun=true`，`POST /runs/<id>/rerun` 新开 attempt |
| 失败轮次文件不发布 | 主容器失败时把该 attempt 目录移入 `data/rejected/`，并删除暂存上传；发布目录永不写入 |
| 迟到上传不能改新一轮状态/文件 | 每个 attempt 有独立 `attempt_token`，每次上传有独立 `upload_token`；结果必须回显两者，否则丢弃；发布文件按 `run+attempt` 分目录 |

## 二、架构

```
                     HTTP（领任务 / 回结果）
  producer 进程  ───────────────────────────►  control (Flask, gunicorn 1 进程多线程)
  主容器：生成文件                              运行状态机（内存）
       │                                          │  发布：原子 rename
       │ 共享卷 /data（相当于 Pod 的 emptyDir）      ▼
  sidecar 进程  ───────────────────────────►  /data/runs|uploads|published|rejected
  边车：复制到 uploads 并校验，回报成功/失败
```

* **compose 模式**：`control`、`producer`、`sidecar` 是三个独立服务，共用一个镜像
  `recon-drill:local`，通过 `command` 区分角色；worker 走 HTTP 领取任务，文件内容只走共享卷。
* **单进程模式**：`flask run` / pytest 时 `DRILL_SCHEDULER=1`，`InProcessWorkers` 以线程
  运行**同一份** producer/sidecar 代码（`StoreClient` 替代 `ApiClient`），所以功能等价、无需容器运行时。
* 状态机在 `app/state.py`；容器逻辑在 `app/workers.py`；HTTP 契约在 `app/__init__.py`。

### 状态

`producing → (uploading) → awaiting_main / produced → published`；失败分支 `main_failed`，
上传失败为 `retrying`。终态 `published` / `main_failed` 不再接受任何 exit/upload 结果。

### 并发的关键约束

1. **attempt_token**：每轮重跑换新 token。旧轮的 exit / produced / upload 结果全部视为 stale。
2. **upload_token**：每次上传换新 token，只有当前 token 的结果被采纳；重复/已被接管的结果丢弃。
3. **producer_token + 心跳租约**：每次派发主容器任务都换新的 `producer_token`；持有者等待退出期间
   按控制面下发的 `heartbeat_interval` 续租（`POST /api/jobs/<id>/heartbeat`）。失联超过
   `DRILL_PRODUCER_LEASE_S`（默认 180s，compose 演示 15s）后任务被回收，健康主容器领到
   `resume=true` 的同一 attempt：**不重写已登记文件**（在途上传正读它），只执行原计划退出步骤。
   被替换持有者的迟到 exit/心跳/登记一律按 `stale producer` 拒绝。
4. **发布原子性**：先写 `.part`、`fsync`、再 `os.replace` 到 `published/<run>/attempt-<n>/`；
   发布前再次比对 staging 与 produced 的 SHA-256/大小。
5. **失败隔离**：`_fail_attempt` 先置 `main_failed`、清空 upload token、隔离文件，再记日志；
   任何此时到达的上传结果都返回 `accepted=false`。
6. **租约回收**：边车崩溃不回报时，上传租约到期记失败并允许重新领取；主容器失联时
   生产者租约到期，任务被健康 worker 接管。两种情况下旧 token 都立即失效。

## 三、启动

### Docker Compose（正式方式）

```bash
docker compose up --build
# 打开 http://localhost:8080
```

三个服务：`control`（Web + 状态机）、`producer`、`sidecar`。数据在 `drill-data` 卷中。
`DRILL_WORKER_TOKEN` 默认 `local-drill-worker`，可用环境变量覆盖；`DRILL_PORT` 可改 Web 端口；
`DRILL_PRODUCER_LEASE_S` 可改主容器租约（compose 默认 15s，便于观察接管；代码默认 180s）。

网页上勾选「模拟主容器崩溃」后启动样例，即可看到完整接管过程：主容器登记文件后失联 →
租约过期 → 健康主容器接管同一轮（复用已登记文件）→ 按计划退出 → 发布并开放下载。
运行卡片会显示「主容器接管 N 次」，事件日志有 `主容器租约过期` / `主容器接管` 两条。

> `control` 必须保持 **单进程多线程**：运行记录在内存里，`--workers 1 --threads 8` 是刻意的。
> 多进程会让各进程看到不同的运行表。

### 无容器运行（本环境实测用）

```bash
python3 -m venv .venv                 # 若系统无 ensurepip，见下
.venv/bin/python -m pip install -r requirements.txt pytest
# 无 ensurepip 时：
#   python3 -m venv --without-pip .venv
#   curl -sS -o /tmp/get-pip.py https://bootstrap.pypa.io/get-pip.py
#   .venv/bin/python /tmp/get-pip.py

# 单进程模式（UI 和 worker 线程同一个进程）
DRILL_SCHEDULER=1 DRILL_DATA_DIR=./data .venv/bin/flask --app app.wsgi run

# 或 compose 同构：gunicorn 控制面 + 两个独立 worker 进程
DRILL_SCHEDULER=0 DRILL_DATA_DIR=./data .venv/bin/gunicorn --bind 0.0.0.0:8080 \
    --workers 1 --threads 8 app.wsgi:app
DRILL_DATA_DIR=./data .venv/bin/python -m app.worker_main --role producer --api http://127.0.0.1:8080
DRILL_DATA_DIR=./data .venv/bin/python -m app.worker_main --role sidecar  --api http://127.0.0.1:8080
```

## 四、实测结果

见 `HANDOFF.md`（收尾核对）中的实测记录与命令输出摘要。测试命令：

```bash
.venv/bin/python -m pytest tests -q          # 28 passed
.venv/bin/python -m scripts.interleave_drill --seed 7   # 迟到上传/重传/重跑交错演练
.venv/bin/python -m scripts.takeover_drill   # 失联接管/迟到回报/慢任务演练
```

## 五、目录

```
app/__init__.py     Flask 工厂、UI 与 worker HTTP 接口
app/state.py        运行状态机 + 文件发布/隔离（线程安全）
app/workers.py      主容器/边车逻辑，ApiClient 与 StoreClient
app/orchestrator.py 单进程模式的 worker 线程
app/worker_main.py  compose 中 producer/sidecar 的入口
app/sample.py       确定性对账文件生成
app/wsgi.py         gunicorn 入口
scripts/interleave_drill.py  迟到上传结果/重传/重跑交错演练
scripts/takeover_drill.py    主容器失联接管/迟到回报/慢任务心跳演练
tests/test_drill.py 端到端 + 状态机单测
Dockerfile / docker-compose.yml
```
