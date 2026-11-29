# EndpointSlice 重分片转发演练（FastAPI）

用本地 FastAPI 服务复现 Kubernetes 重新分片期间 EndpointSlice 的行为，并把
`GET /` 转发到两台样例后端中的一台。核心目标：

- **同一后端短暂出现在两份 EndpointSlice**：只要任一就绪分片仍把它标为就绪，
  它就能接新请求；轮询中每个地址只算一次。
- **没有就绪地址**：转发返回 `503`。
- **订阅断线后全量重列**：可分多批提交完整分片清单；全部到齐前继续用旧表转发，
  到齐后一次性原子换表。
- **迟到事件隔离**：已断开的订阅再提交事件会被拒绝，且不影响当前转发表。
- **慢后端不阻塞控制面**：转发名额（并发上限）只约束 `GET /`；名额被占满时，
  分片更新仍然立即生效，`/status` 立即可查到新表。满额时 `GET /` 排队等名额，
  拿到名额后才按**当时**的表选路；等位期间换表，排队请求发往新目标，已发出的
  请求照常结束。
- **可视化**：`/docs`（Swagger UI）可直接完成迁片、重列和转发的全部演示；
  `/status` 展示当前分片表、地址来源、轮询位置、转发名额占用与计数。

## 目录

```
app/
  main.py        FastAPI 路由（转发、订阅、重列、状态）
  service.py     分片状态机：增量事件、分批全量重列、原子换表
  registry.py    分片 -> 去重就绪地址快照 + 轮询游标
  forwarder.py   异步 HTTP GET（共享连接池）
  limiter.py     转发名额：并发上限、排队、名额归还与统计
  backend.py     两台样例后端（返回自身身份，可设应答延时）
  schemas.py     请求/响应模型与地址校验
scripts/demo.sh  端到端演练脚本（真实 HTTP，带断言）
tests/           pytest 用例（stub 掉出站请求）
Dockerfile.backend / Dockerfile.gateway / docker-compose.yml
```

## 启动

```bash
docker compose up --build -d
docker compose ps            # backend-a / backend-b / gateway 均 healthy
```

- 网关：<http://127.0.0.1:8000>，文档：<http://127.0.0.1:8000/docs>
- 样例后端：`backend-a:9000`、`backend-b:9000`（仅在 compose 网络内暴露）；
  另把 `127.0.0.1:9101` / `127.0.0.1:9102` 绑定到它们，供宿主机上的
  `scripts/demo.sh` 调用 `/admin/delay` 调整应答延时。
- 网关启动时用 `DRILL_INITIAL_SLICES` 载入初始分片（见 `docker-compose.yml`），
  两台后端各就绪一条地址。

可调环境变量（`docker-compose.yml` 已给出默认值）：

| 变量 | 默认 | 作用 |
| --- | --- | --- |
| `DRILL_FORWARD_CONCURRENCY` | `4` | 转发并发上限（名额数）；只约束 `GET /` |
| `DRILL_QUEUE_TIMEOUT` | `0` | 等名额的超时秒数，`0` 表示一直等；超时返回 `504 forward_queue_timeout` |
| `DRILL_FORWARD_TIMEOUT` | `10` | 单次后端调用的超时秒数（需大于演示用的应答延时） |
| `DRILL_BACKEND_DELAY` | `0` | 样例后端 `/` 的初始应答延时（秒），运行期可改 |
| `DRILL_ADMISSION_DELAY` | `0` | 仅演练用：拿到名额后、选路前的延时，便于稳定观察等位窗口 |

例如让两台后端各慢 2 秒、同时只给 2 个转发名额：

```bash
DRILL_BACKEND_DELAY=2 DRILL_FORWARD_CONCURRENCY=2 docker compose up --build -d
```

（也可运行期调用 `POST http://127.0.0.1:9101/admin/delay {"delay_s":2}`，
`GET /admin/delay` 查看当前值；健康检查不受延时影响。）

不想用 Docker 时也可直接本机跑：

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements-dev.txt
BACKEND_NAME=backend-a BACKEND_ID=a .venv/bin/uvicorn app.backend:app --port 19001 &
BACKEND_NAME=backend-b BACKEND_ID=b .venv/bin/uvicorn app.backend:app --port 19002 &
DRILL_FORWARD_CONCURRENCY=2 DRILL_FORWARD_TIMEOUT=10 \
  .venv/bin/uvicorn app.main:app --port 18000 &
DRILL_A=http://127.0.0.1:19001 DRILL_B=http://127.0.0.1:19002 \
DRILL_A_ADMIN=http://127.0.0.1:19001 DRILL_B_ADMIN=http://127.0.0.1:19002 \
  ./scripts/demo.sh http://127.0.0.1:18000
```

## 在 `/docs` 演示

下面的顺序与 `scripts/demo.sh` 一致，都可以在 Swagger UI 里逐条点。

1. **载入初始表** — `POST /admin/reset`
   ```json
   {"slices":[{"name":"demo-slice-a","endpoints":[
     {"address":"http://backend-a:9000","ready":true},
     {"address":"http://backend-b:9000","ready":true}]}]}
   ```
2. **迁片** — `POST /subscription` 拿到 `session_id`，再
   `POST /subscription/{id}/events`（Swagger 里已内置示例）：
   ```json
   {"events":[
     {"kind":"upsert","slice_name":"demo-slice-a","endpoints":[
       {"address":"http://backend-a:9000","ready":true},
       {"address":"http://backend-b:9000","ready":true}]},
     {"kind":"upsert","slice_name":"demo-slice-b","endpoints":[
       {"address":"http://backend-a:9000","ready":true}]}]}
   ```
   连续 `GET /`：`backend-a` 与 `backend-b` 仍各占一半；`/status` 的
   `address_sources` 显示 A 同时被两片引用，但 `ready_addresses` 里只出现一次。
3. **就绪 OR / 503** — 把 `demo-slice-a` 里两个地址标成 `ready:false`、只留
   `demo-slice-b` 标 A 就绪：`GET /` 仍命中 A；删除 `demo-slice-b` 后 `GET /`
   返回 `503`（`code=no_ready_endpoint`）。
4. **断线 + 全量重列** — `DELETE /subscription/{id}` 断开订阅；
   再 `POST /resync`（body 为 `{"total_batches":2}`），用
   `POST /resync/{rid}/batches` 乱序提交两批。提交第 1 批后 `GET /` 仍用旧表，
   第 2 批到齐时响应里 `complete:true` 并返回新 `ready_addresses`，之后转发才切换。
   未收齐时可用 `DELETE /resync/{rid}` 放弃，旧表保持不变。
5. **迟到事件** — 用断开前拿到的 `session_id` 再提交事件：返回 `409`，
   `GET /status` 显示分片表未变。
6. **观察** — `GET /status` 看 `generation`、`address_sources`、
   `round_robin_cursor`、`selections`、`forwarding` 与 `recent_events`。

### 慢后端占满名额时更新并查表

1. 打开两个终端，先让两台后端变慢：`POST /admin/delay`（每个后端都提供）
   ```json
   {"delay_s":2}
   ```
   （compose 里对宿主机暴露为 `http://127.0.0.1:9101/admin/delay`、
   `http://127.0.0.1:9102/admin/delay`；也可用 `GET /admin/delay` 查看）。
2. 按 `/status` 的 `forwarding.max_concurrency`（默认 4）在终端里并发发起
   `GET /`，把名额占满：
   ```bash
   for i in $(seq 4); do curl -s http://127.0.0.1:8000/ & done
   curl -s http://127.0.0.1:8000/status     # in_flight=4，GET / 立即返回
   ```
3. 名额占满期间照样 `POST /subscription` 并提交 `upsert`（把表从 A 切到 B），
   再 `GET /status`：返回立即到达，`ready_addresses` 已是 B。
4. 这时再发一个 `GET /`：它会排队；前面的请求结束后它拿到名额，按新表选中
   `backend-b`，响应里的 `waited_s` 大于 0。原先已发往 A 的请求仍以 200 结束。
5. `POST /admin/delay {"delay_s":0}` 把延时调回 0。

## 行为约定

| 场景 | 行为 |
| --- | --- |
| 地址在多片中出现 | 是否就绪 = 各分片 `ready` 的 OR；轮询按地址去重 |
| 增量事件 | 整片 `upsert` 替换同名分片；`delete` 删片；一批事件一次提交 |
| 重列提交批次 | 可乱序、可空批；未收齐前转发使用旧快照 |
| 重列收齐 | 合并后一次性构建新快照并整体替换，`generation + 1` |
| 无就绪地址 | `GET /` 返回 `503 no_ready_endpoint` |
| 选中后端不可达 | 返回 `503 upstream_error`（后端有响应但非 200 时为 `502`） |
| 转发名额用满 | 新 `GET /` 先排队；更新、`/status`、`/docs` 不排队也不占名额 |
| 名额归还 | 后端应答（200 / 非 200）、超时、传输错误或客户端取消后立即归还 |
| 等名额超时 | `DRILL_QUEUE_TIMEOUT > 0` 且排队超过该秒数：`504 forward_queue_timeout` |
| 拿到名额时选路 | 按**拿到名额那一刻**的表选路；等位期间换表，排队请求发往新目标 |
| 已发出的请求 | 不因换表而中断或改目标，照常以自己的结果结束 |
| 断开订阅 | 转发表保持不变；后续事件 `409`，计数 `events_rejected` |
| 重列期间 | 拒绝开启新订阅和提交增量事件，避免与全量清单互相覆盖 |

实现要点：读路径（选地址、`/status`）只在锁内取一次不可变快照引用，转发本身
不持锁；写路径先构建完整新快照再整体赋值，所以任何时刻读到的都是整张旧表或
整张新表。转发路径改为异步（`httpx.AsyncClient` + 连接池），名额用只挂起
协程的信号量管理，不让慢后端阻塞事件循环——这正是“满载时更新与 `/status`
仍然即时”的关键。`/status` 的 `forwarding` 字段给出 `max_concurrency`、
`in_flight`、`waiting`、`peak_in_flight`、`peak_waiting`、`acquired_total`。

## 自测

```bash
.venv/bin/ruff check app tests
.venv/bin/python -m pytest          # 21 passed
./scripts/demo.sh http://127.0.0.1:8000
```

`pytest` 覆盖：多片同址去重、就绪 OR、503、轮询顺序、增量增删、乱序分批重列、
收齐前旧表、收齐后换表、重列放弃、迟到事件拒绝、重列期间拒绝增量、跨批复用
分片名冲突、未知 ID、输入校验、原子换表期间并发读不出现混合表、`/status` 计数；
以及转发名额：满额时更新与查表仍即时、`in_flight`/`waiting` 统计、失败/超时后
名额归还、排队超时 504 不泄漏名额、等位期间换表后排队请求改发新目标。

`scripts/demo.sh` 在原有 10 段之后追加：满载时更新并查表（记录耗时）、
并发超过上限全部完成且 `in_flight` 归零、等位期间 A→B 切换后排队请求发往 B
而先前发往 A 的请求全部 200。

## 已知边界（余项）

- 状态在进程内存中，单 worker；重启即清空，未做多副本共享或持久化。
- 转发名额是**进程内**上限；多 worker 或多副本部署时需换成共享限流，否则总
  并发会是“每进程名额 × 副本数”。
- 名额只按请求计数，不区分目标后端；某个后端慢会占用名额并让所有 `GET /`
  （不论目标）一起排队，这是“满额先排队”语义的直接结果。
- 队列无上限、无优先级：按先来后到发放名额；`DRILL_QUEUE_TIMEOUT=0` 意味着
  请求会一直等，调用方需自行设置客户端超时。
- 演练用基础 URL（如 `http://backend-a:9000`）代替 EndpointSlice 里的 IP，
  便于跨容器直连；接入真实集群时需把地址换成 `ip:port` 并配套解析。
- 全量重列目前要求先断开订阅；如果运行期仍有活动订阅，重列接口会返回 `409`。
- 选中后端失败不会自动重试另一台（演练只关心选路与分片表语义）。
- `/admin/delay` 等演练端点没有鉴权，样例后端只应在演练环境使用。
