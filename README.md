# 开环压测服务 + 可调时延样例

发版前压测工具：`loadgen` 按固定间隔排出计划并向目标实发请求（开环），`target` 是响应时延可调的本地 HTTP 样例。值班员可分别核算压测端的漏发与目标端的响应耗时。

## 快速开始

```bash
docker compose up --build
# 压测服务:  http://localhost:8000/docs
# 样例服务:  http://localhost:8001/docs
```

无 Docker 时本地直跑（效果与 compose 相同的两条命令）：

```bash
pip install -r requirements.txt
uvicorn app.target.main:app --port 8001 &
uvicorn app.loadgen.main:app --port 8000 &
# 此时 target_url 用 http://localhost:8001/echo（compose 网络内用 http://target:8001/echo）
```

## 从 /docs 试跑

1. 打开 `http://localhost:8000/docs` → `POST /runs` → Try it out。
2. 请求体内置三个示例，直接选用即可：
   - **快响应**：目标 20ms 时延、名额 20 → 预期全部成功，无漏发无超时；
   - **名额占满（skip）**：目标 800ms 时延、名额仅 4、时限 0.3s → 预期大量漏发 + 超时；
   - **名额占满（wait）**：同上但等空位 → 部分请求在本间隔内等到名额后发出。
3. 用返回的 `id` 调 `GET /runs/{id}` 看汇总，`GET /runs/{id}/requests` 看逐次明细。
4. 样例服务的时延可在 `http://localhost:8001/docs` 调：`POST /config` 改全局默认，`GET /echo?delay_ms=X` 逐请求覆盖。

命令行复跑（仅标准库）：`python3 scripts/run_scenario.py '<target_url>' <rate> <duration> <max_in_flight> <timeout> <skip|wait>`

端到端验收（新建回执、并发轮询、迟到响应、汇总 O(1)）：`python3 scripts/verify.py`（需两个服务已在 8000/8001 启动）。

## 压测参数（POST /runs）

| 字段 | 含义 |
|---|---|
| `target_url` | 目标地址 |
| `rate` | 压测速率（计划请求数/秒），间隔 = 1/rate |
| `duration_seconds` | 持续时间；计划数 = rate × duration |
| `max_in_flight` | 在途上限（并发名额） |
| `response_timeout_seconds` | 响应时限：发出后到时未收完响应即记超时 |
| `on_full` | 名额占满时：`skip` 直接跳过记漏发；`wait` 在本间隔内等空位，等不到记漏发 |
| `http_timeout_seconds` | 可选，底层 HTTP 硬超时兜底，缺省 max(30, 4×响应时限) |

## 语义约定

- **开环**：全部计划时刻启动前一次性排定，发送情况不影响后续计划时刻。
- **到点处理**：有空位就发；满了按 `on_full` 跳过或只在本间隔内等空位；等到的按实际发出时刻记发前等待。
- **超时**：发出后 `response_timeout_seconds` 内未收完响应记 `timeout`；HTTP 调用不中断，**结束才归还名额**，迟到的响应仍算超时（结果记入 `late_*` 字段）。
- **名额**：只在 HTTP 调用彻底结束时归还，因此慢目标会真实占住名额、挤压后续计划。
- **计时**：成功请求分开记录 `wait_before_send_ms`（实发−计划）与 `response_latency_ms`（实发→收完响应）。

## 报告

- `GET /runs/{id}` → 汇总：`planned / sent / missed / timeout / success / error / pending / in_flight / peak_in_flight`，以及成功请求的响应耗时与实发请求的发前等待统计（min/avg/max）。
- `GET /runs` → 运行列表：每轮一条同结构汇总。
- `GET /runs/{id}/requests` → 按计划时刻（seq）列出各次：状态、计划/实发时刻（相对偏移 + 墙钟）、发前等待、响应耗时、状态码、迟到结果。
- 状态取值：`pending`（未到时/未处理）、`in_flight`、`success`、`timeout`、`error`（传输层失败）、`missed`（漏发）。
- 恒等式便于核算：`planned = sent + missed + pending`，`sent = success + timeout + error + in_flight`（结束态 `pending = in_flight = 0`）。
- **同一时点**：`report()` 在锁内一次性截取运行状态、各级计数、峰值与时延统计；汇总各字段之间不会出现"有响应耗时样本但成功数为零"之类的跨时点错位。原文各字段均保留，另加 `sampled_at`（取值时点）。

### 汇总语义

- `planned`：发起时固定 = `round(rate × duration)`；新建回执即给出。
- `pending`：尚未到点的计划，运行中随调度递减，结束后恒为 0。
- `sent`：实际发出的请求（含在途、成功、超时、错误）。
- `wait_before_send_ms`：只统计实际发出的请求（实发−计划），漏发不计。
- `response_latency_ms`：只统计**按时成功**的请求；超时/错误与迟到响应不计入，迟到结果只写在明细的 `late_*` 字段。
- 单轮汇总读取 O(1)：计数与 min/avg/max 由递增器维护，耗时与明细条数无关。

## 实测结果（本环境直跑 uvicorn，与 compose 同命令）

| 场景 | 参数 | 结果 |
|---|---|---|
| A 快响应 | 20ms 时延，rate=50，2s，名额 20，时限 2s，skip | 新建回执 planned=100/pending=100；结束 planned 100 / 实发 100 / 漏发 0 / 超时 0；响应耗时 count=100 avg 24.3ms；发前等待 count=100 avg 0.26ms |
| B 名额占满 skip | 800ms 时延，rate=20，3s，名额 4，时限 0.3s | 计划 60 / 实发 16 / 漏发 44 / 超时 16；响应耗时统计为空（超时不计）；16 条超时明细均带迟到响应 ~805ms |
| C 名额占满 wait | 120ms 时延，rate=20，3s，名额 2，时限 2s，wait | 计划 60 / 实发 49 全成功 / 漏发 11；发前等待 count=49（=实发）avg 23.9ms；响应耗时 avg 123.4ms |
| D 目标不可达 | http://127.0.0.1:9/x，rate=10，5s | error 计数随实发增长，名额正常归还 |
| E 并发轮询 | 4 线程同时轮询单轮/运行列表/明细 | 约 1600 次读取，不变式 0 违例 |
| F 汇总 O(1) | 100 条 vs 36000 条明细 | 汇总读取 avg 6.1ms vs 4.8ms（不随明细增长） |

核对均通过：`planned = sent + missed + pending`、`sent = success + timeout + error + in_flight`、`peak_in_flight ≤ max_in_flight`、`响应耗时样本数 = 成功数`。

## 文件结构

```
app/loadgen/engine.py   调度引擎：计划排布、名额池、超时判定、增量统计
app/loadgen/main.py     压测服务 API
app/loadgen/schemas.py  参数模型（含 /docs 示例）
app/target/main.py      可调时延样例服务
scripts/run_scenario.py 试跑/核对脚本（仅标准库）
Dockerfile / docker-compose.yml
```

## 待补项

- 本环境无 Docker 守护进程，`docker-compose.yml` 未实际执行过；已用与 compose 完全相同的 uvicorn 命令本地验证两个服务。建议在有 Docker 的机器上 `docker compose up --build` 复核一次。
- 仅支持 GET、无自定义请求头/请求体；压测目标鉴权、POST 压测需扩展。
- 运行历史仅存内存、无保留期与清理；无中途取消接口（DELETE /runs/{id}）。
- 无速率突变/爬坡（ramp-up）计划，无分位数（p95/p99）统计，目前只有 min/avg/max（增量统计也不保留样本，无法补算分位数）。
- 高并发（>数千 RPS）未压测过；如需大规模，建议多 worker 或分布式改造。
- 单进程事件循环 + 线程锁：Uvicorn 多 worker 下 `RUNS` 不共享，需外部存储才能跨进程查询。

