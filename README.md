# muse-image-queue

> Muse 出图的异步任务队列：**单进程 + 内存队列 + HTTP 长轮询**，零第三方依赖。
> 客户端投递 prompt 拿 `job_id`，Muse worker 领取任务生成图片并回写路径，客户端再取结果。

状态：**可运行的最小实现**（冒烟测试 24 项全绿）。真实 Muse 生成能力尚未接入，见文末「交接任务」。

---

## 1. 需求与背景

### 要解决的问题

Muse（AI 助手）的画图能力有三个硬约束：

1. **慢**：单张图几十秒到几分钟，同步调用会让客户端长时间挂起
2. **额度有限**：周免费额度折算约数百张，一次失败重试就是真金白银
3. **不能并发**：一个账号同时只能跑一轮生成，多请求必须排队

所以需要一层队列，把「提交」和「生成」解耦，并且**不能因为客户端掉线、服务重启把额度白烧掉**。

### 目标

- 客户端提交即返回，不阻塞
- 任务有明确状态，可查询、可取消
- 失败可重试、超时可回收、重试耗尽进死信
- 任务不重复执行（幂等键 + 领取锁 + 回写围栏）
- 额度耗尽时可整体暂停，任务排队而不是丢失

### 非目标（明确不做）

- 不做秒级同步出图
- 不做多机部署 / 多 worker 共享队列（单进程内存队列，见「已知限制」）
- 不做图片持久化 / 备份 / 历史归档
- 不做用户体系、计费、配额分配

---

## 2. 技术方案

### 选型：Node + `node:http`，零依赖

| 方案 | 结论 | 原因 |
|---|---|---|
| **Node + node:http（本方案）** | ✅ 采用 | 长轮询本质是「挂起请求等事件」，正是异步模型的原生形状；零依赖、单文件、`node:22-alpine` 直接跑 |
| PostgreSQL 单表队列 | ❌ 放弃 | 单 worker、分钟级、周几百张的量级，吞吐不是瓶颈；多一个组件、一套 schema、一份备份策略，收益为零 |
| Redis / RabbitMQ | ❌ 放弃 | 同上，且丢失历史与可读性 |
| Express / Fastify | ❌ 不用 | `node:http` 手写四个路由十几行，少一层供应链依赖 |
| Python + FastAPI | ⚠️ 备选 | 可读性好，但本机 Python 没有 pip/ensurepip，需先补工具链或走 docker 镜像 |
| WebSocket / SSE | ❌ 不用 | 手机切后台、锁屏、换网全断，还要写重连+补发+去重；Nginx/Cloudflare 还有闲置超时。长轮询用普通请求拿到 90% 收益 |

### 关键设计决策

1. **长轮询而不是推送**
   `GET /jobs/next?wait=30`（worker）与 `GET /jobs/:id?wait=30`（客户端）都是普通 HTTP 请求；
   没数据就挂 30 秒再返回，断线重连 = 重发请求，不需要任何重连状态机。

2. **图片不经过本服务**
   worker 直接把图写到 `DATA_DIR`，队列里只保存**相对路径**，HTTP 只提供 `/files/:name` 读取。
   好处：队列服务重启不影响已生成的图；数据库/内存里永远不会出现二进制。

3. **内存状态 + JSONL 事件日志**
   状态全在 `Map` 里（重启即丢，见限制）；但每次状态变更都追加一行 JSON 到 `logs/events.jsonl`，
   这是事后排查「为什么这张没出来」的唯一依据。

4. **租约（lease）+ 心跳 + 回写围栏**
   领取任务时写入 `worker_id` + `lease_until`（默认 15 分钟）。长任务可 `POST /jobs/:id/heartbeat` 续租。
   超时未回写 → 自动回收。**回写必须带 `worker_id`**，不匹配一律 409，防止任务被回收后旧 worker 覆盖结果。

5. **额度暂停开关**
   `POST /admin/pause {paused:true, reason:"quota"}` 后，worker 领取 204/503，新提交返回 503；
   任务留在队列里，额度恢复后 `paused:false` 继续消费。

---

## 3. 架构

```
            POST /jobs                     GET /jobs/next?wait=30
 client ────────────────┐            ┌──────────────────── worker (Muse)
   ▲                    ▼            ▼
   │            ┌───────────────────────────┐
   │            │  muse-image-queue         │
   │  GET       │  ├─ Map<job_id, Job>      │
   └────────────┤  ├─ queue[] (FIFO)        │
     /jobs/:id  │  ├─ waiters (长轮询)      │      POST /jobs/:id/result
     ?wait=30   │  ├─ 5s 租约回收协程       │◄────────────────────────┐
                │  └─ JSONL 事件日志        │                          │
                └───────────┬───────────────┘                          │
                            │ /files/:name                             │
                            ▼                                          │
                    DATA_DIR (public/)  ◄──────────────────────────────┘
                            ▲                                  写图片文件
                            │
                    client 下载图片
```

三方角色：

- **client（生产者 / 结果消费者）**：提交 prompt，长轮询等 `done`，按 `result_url` 下载
- **queue（本服务）**：状态机 + 长轮询 + 租约 + 限流/暂停
- **worker（消费者 / 结果生产者）**：领取任务 → 调用 Muse 生成 → 下载字节 → 写入 `DATA_DIR` → 回写结果路径

---

## 4. 状态机

```
                    ┌──────── cancel ────────┐
                    ▼                        │
  提交 ──► queued ──► processing ──► done     │
              ▲            │                 │
              │            ├─► failed(可重试) ─┘  (attempts < max)
              └────────────┘
                           │
                           └─► dead (attempts >= max 或参数非法)
```

| 状态 | 含义 | 进入条件 |
|---|---|---|
| `queued` | 等待领取（含等待退避重试） | 提交时；可重试失败且未耗尽 |
| `processing` | worker 已领取，正在生成 | 领取成功 |
| `done` | 成功，`result_url` 可用 | 回写 `ok=true` |
| `dead` | 重试耗尽或不可重试，不再自动处理 | `attempts >= max_attempts` 或 `retryable=false` |
| `canceled` | 客户端主动取消 | 仅 `queued` 可取消 |

**重试退避**：第 1/2/3 次失败后分别等待 30s / 120s / 300s（`CFG.backoffMs`）。

**租约回收**：每 5 秒扫描 `processing` 且 `lease_until < now` 的任务 →
未耗尽回 `queued`（带退避），已耗尽进 `dead`（`error_code=lease_expired`）。

---

## 5. API 契约

所有接口（除 `/health` 与 `/openapi.json`）都需要请求头：

```
Authorization: Bearer $QUEUE_TOKEN
Content-Type: application/json
```

### `POST /jobs` — 投递任务

```json
{
  "prompt": "一只戴围巾的橘猫在窗台看雪",
  "negative_prompt": null,
  "width": 1024,
  "height": 1536,
  "params": { "style": "anime" },
  "priority": 100,
  "max_attempts": 3,
  "idempotency_key": "user-123-20261207-001"
}
```

改图 · 首次（原图已由客户端直传对象存储）：

```json
{
  "job_type": "edit",
  "edit_prompt": "把上衣换成黑色，其他不变",
  "source_image_url": "https://oss.internal/in/uuid.png?X-Amz-Signature=…",
  "preserve": "保持人物面部、发型、构图与原始画风不变",
  "params": { "output_format": "png" },
  "idempotency_key": "client-20261208-0007"
}
```

改图 · 链式（接上一张继续改）：

```json
{
  "job_type": "edit",
  "edit_prompt": "把裙子换成白色，其他不变",
  "parent_job_id": "11111111-2222-3333-4444-555555555555",
  "preserve": "保持人物面部、发型、构图与原始画风不变"
}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `job_type` | – | `generate` / `edit`，默认 `generate`，建后不可变 |
| `prompt` | generate ✅ / edit – | generate 必填；edit 可空（填了只作整体风格补充，不替代 `edit_prompt`）。≤ 4000 字符 |
| `edit_prompt` | edit ✅ | 只写「要改什么、改成什么」。generate 任务**不得**携带（`invalid_task`） |
| `source_image_url` | edit 首次 ✅ | 原图在对象存储的地址。队列**不下载**、不校验可达性 |
| `parent_job_id` | – | 链式改图时指向被改的父任务（UUID）。generate 任务**不得**携带（`invalid_task`） |
| `preserve` | – | 要保留不变的元素，自然语言原样存，worker 必须原样纳入改图要求 |
| `ref_image_url` | – | v1 历史别名，**新任务不应再写**，改用 `source_image_url` |
| `negative_prompt` | – | 不希望出现的内容，generate / edit 均可用 |
| `priority` | – | 数值**越小越优先**，默认 100 |
| `max_attempts` | – | 默认 3（含首次） |
| `idempotency_key` | – | 24 小时内同 key 只建一个任务 |

**队列侧只校验字段形态**（类型枚举、必填、互斥、`parent_job_id` 为 UUID）。
底图来源解析、父任务是否存在与是否 `done`、`source_image_url` 与父结果是否一致（`SOURCE_CONFLICT`）
全部属于 **worker 领取后的权威校验**，队列不插手——否则就会长出「第二个业务组件」。

返回 `201`：`{ "job_id": "...", "status": "queued", "deduped": false }`
幂等命中返回 `200` + `deduped: true`。

错误：`400 bad_job_type`（job_type 非法）/ `400 bad_prompt` / `400 bad_edit_prompt` /
`400 invalid_task`（互斥违规、`parent_job_id` 非 UUID）/ `413` body 过大 /
`429 queue_full`（积压达 `MAX_QUEUE`）/ `503 paused`。

### `GET /jobs/:id?wait=30` — 查状态（长轮询）

`wait` 为等待秒数（上限 `MAX_WAIT_MS`，默认 60）。命中 `done/dead/canceled` 立即返回，否则挂起至超时。

返回 `200`：

```json
{
  "job_id": "…", "id": "…", "job_type": "edit", "status": "done",
  "prompt": null, "edit_prompt": "把上衣换成黑色",
  "source_image_url": null, "ref_image_url": null,
  "parent_job_id": "11111111-2222-3333-4444-555555555555",
  "parent": { "job_id": "11111111-…", "status": "done", "result_url": "/files/<job_id>.png" },
  "preserve": "保持人物面部、发型、构图与原始画风不变",
  "negative_prompt": null, "width": null, "height": null, "params": {},
  "attempts": 1, "max_attempts": 3, "priority": 100,
  "result_path": "/app/public/<job_id>.png",
  "result_url": "/files/<job_id>.png",
  "error_code": null, "error_message": null,
  "created_at": "…", "started_at": "…", "finished_at": "…", "next_retry_at": null
}
```

`job_id` 与 `id` 是同一个值（`job_id` 为新名，`id` 保留兼容）。
`parent` 是**父任务摘要**：无 `parent_job_id` 时为 `null`；父任务存在但已被 GC、
与父任务压根不存在，**都是 `null`**，worker 应统一按 `PARENT_NOT_FOUND` 处理。

### `GET /jobs/next?wait=30&worker_id=w1` — 领取任务（worker 专用）

有活立即返回 `200 { job, lease_ms }` 并把任务置为 `processing`；没活挂起，超时返回 **`204 No Content`**。
暂停中返回 `503 paused`。

`job` 即**唤醒载荷**，形状与 `GET /jobs/:id` 完全一致（含 `job_type` / `edit_prompt` /
`source_image_url` / `parent` / `preserve`）。脚本只需原样转交 worker，**不得先下载原图再转交**——
worker 凭 `parent.result_url` 或 `source_image_url` 自行下载底图。

### `POST /jobs/:id/heartbeat` — 续租（长任务用）

```json
{ "worker_id": "w1" }
```
成功 `200 { ok, lease_until }`；非持有者 `409 not_owner`。

### `POST /jobs/:id/result` — 回写结果（worker 专用）

成功：

```json
{ "worker_id": "w1", "ok": true, "result_path": "/app/public/<job_id>.png",
  "content_type": "image/png", "size_bytes": 123456 }
```

失败：

```json
{ "worker_id": "w1", "ok": false, "retryable": true,
  "error_code": "quota_exhausted", "error_message": "周额度用完" }
```

围栏校验：任务必须是 `processing` 且 `worker_id` 一致，否则 `409 stale_worker`。

### `POST /jobs/:id/cancel` — 取消

仅 `queued` 可取消 → `200 { status: "canceled" }`；其他状态 `409 not_cancelable`。

### `POST /uploads` — 上传原图（改图底图入口）

替代对象存储：把原图传给本服务，拿到一个 worker 能直接读的绝对地址，填进 `source_image_url` 即可。

```bash
curl -s -X POST http://127.0.0.1:8787/uploads \
  -H "Authorization: Bearer $QUEUE_TOKEN" \
  -H 'content-type: image/png' \
  --data-binary @origin.png
```

```json
{
  "name": "up-15e11bdc-...png",
  "url": "http://127.0.0.1:8787/files/up-15e11bdc-...png",
  "path": "/app/public/up-15e11bdc-...png",
  "size_bytes": 204800,
  "content_type": "image/png",
  "requires_token": true
}
```

| 要点 | 说明 |
|---|---|
| 请求体 | **裸二进制图片**，不支持 `multipart/form-data`（零依赖，不解析 form） |
| 类型识别 | 按**魔数**判断，不信 `Content-Type`；只收 **PNG / JPEG / WebP**，其余 `400 not_image` |
| 体积上限 | `UPLOAD_MAX_BYTES`（默认 20 MB），超出 `413 payload_too_large` |
| 写入鉴权 | **永远需要 token**，即使 `FILES_REQUIRE_TOKEN=false` 也一样（该配置只影响读取） |
| 落盘位置 | `DATA_DIR/up-<uuid>.<ext>`，与任务结果图同一目录，都经 `/files/` 取 |
| 返回的 `url` | 绝对地址。前缀优先取 `PUBLIC_BASE_URL`，否则用请求头 Host（并尊重 `X-Forwarded-Proto`） |
| `requires_token` | 告诉你当前 `FILES_REQUIRE_TOKEN` 是哪种模式，决定取图要不要带 `Authorization` |

不做解码，所以不校验图片是否完整可用；也不做去重和清理（与结果图同策略，由外部处理）。

### `GET /files/:name` — 取图片

任务结果图与上传的原图都从这里取，文件名是 UUID，不可枚举。支持 `png/jpg/webp/gif/avif`。

**鉴权可配置**：默认需要 token；把 `FILES_REQUIRE_TOKEN` 设为 `false` 后，所有图片免 token 匿名可读——
这是为了开改图时让 worker 能直接 `fetch` 底图。注意这个开关是**全局**的，结果图也会一起公开。

### `GET /openapi.json`（免鉴权）— 接口规格

返回本文档对应的 OpenAPI 3.0.3 规格（约 37 KB），供第三方 agent / 代码生成器直接接入。
免鉴权，因为调用方在拿到 `QUEUE_TOKEN` 之前就需要先读到接口描述；内容不含任何密钥。

```bash
curl -s http://127.0.0.1:8787/openapi.json -o openapi.json
# 用任意 OpenAPI 工具校验或生成客户端
```

同一份文档也通过 **`GET /.well-known/openapi.json`** 提供，两个路径响应内容完全相同，前者给人看，后者给自动发现工具用。

规格里写明了：三方角色分工、鉴权方式、统一错误体、任务状态机、长轮询语义、
改图字段与父子链、以及“重启丢任务 / 终态 10 分钟 GC / `result_url` 不是对象存储地址”这些限制。

> 文件缺失时服务不会终止，只打一条 `[warn]`，此路由返回 `404 not_found`。

### `GET /health`（免鉴权）

```json
{ "ok": true, "paused": false, "queued": 3, "processing": 1, "uptime_s": 128 }
```

### `GET /stats` — 运维统计

`queued / processing / done / dead / canceled / oldest_queued_age_s / paused`。
建议对着 `oldest_queued_age_s` 和 `done` 做告警：队头等待过久说明 worker 挂了；`done` 增速过快说明额度要烧完。

### `POST /admin/pause` — 暂停/恢复

```json
{ "paused": true, "reason": "quota_exhausted", "until": "2026-12-08T00:00:00Z" }
```

### 错误码约定

| code | HTTP | 处理建议 |
|---|---|---|
| `bad_prompt` / `bad_edit_prompt` / `bad_result` | 400 | 客户端改参数重投 |
| `bad_job_type` / `invalid_task` | 400 | `job_type` 非法，或缺必填、互斥违规、`parent_job_id` 非 UUID |
| `not_image` | 400 | 上传内容不是 PNG / JPEG / WebP（按魔数判断） |
| `unauthorized` | 401 | 检查 token |
| `not_found` | 404 | 任务不存在（可能因重启丢失） |
| `stale_worker` / `not_owner` | 409 | worker 丢弃本次结果，不要重试回写 |
| `not_cancelable` | 409 | 状态已不可取消 |
| `payload_too_large` | 413 | 上传超过 `UPLOAD_MAX_BYTES`；JSON 接口超 64 KiB 时 code 仍为 `internal` |
| `queue_full` | 429 | 客户端退避 |
| `paused` | 503 | worker 等待，客户端提示「排队中」 |

---

## 6. 部署

### 本机直接跑（开发）

```bash
cp .env.example .env       # 填一个够长的 QUEUE_TOKEN
node server.js
node examples/worker.js    # 另开一个终端
node examples/client.js "一只猫在打网球"
```

### 改接口后必须跑的两件事

```bash
node test/smoke.mjs           # 行为基线：24 项断言
node scripts/check-openapi.mjs # 契约漂移：openapi.json 与真实响应是否一致
```

`check-openapi.mjs` 自起一个临时服务，做三件事：
验证文档里每个 path+method 都真实存在（不是 `no_route`）、真实任务响应的字段集与 `Job` schema 完全相等、
文档声明的可写字段都真的被接受并原值回显。它抓的是「代码改了但文档没跟上」。

### Docker（推荐）

```bash
cp .env.example .env
docker compose up -d --build
docker compose logs -f
```

- 端口只绑 `127.0.0.1:8787`，**不要直接暴露公网**
- worker 在另一台机器时走 Tailscale / WireGuard / SSH 隧道
- `public/` 与 `logs/` 挂到宿主机，方便查看和搬走

### 环境变量

| 变量 | 默认 | 说明 |
|---|---|---|
| `QUEUE_TOKEN` | 无（必填） | 未设置直接拒绝启动 |
| `PORT` / `HOST` | 8787 / 127.0.0.1 | 监听地址 |
| `DATA_DIR` | `./public` | 图片目录（任务结果图 + 上传的原图） |
| `LOG_DIR` | `./logs` | 事件日志目录 |
| `MAX_QUEUE` | 200 | 积压上限，超过拒绝新任务 |
| `LEASE_MS` | 900000 | 租约时长（15 分钟） |
| `MAX_WAIT_MS` | 60000 | 长轮询上限 |
| `DEFAULT_ATTEMPTS` | 3 | 默认最大尝试次数 |
| `FILES_REQUIRE_TOKEN` | `true` | `/files/` 读访问是否需 token；`false` 则图片全公开（上传仍需 token） |
| `PUBLIC_BASE_URL` | 空 | 上传返回的绝对地址前缀；空则用请求 Host 拼 |
| `UPLOAD_MAX_BYTES` | 20971520 | 上传体积上限（20 MB） |

---

## 7. 运维

- **健康检查**：`GET /health`（免鉴权，Docker healthcheck 已配置）
- **队列积压**：`GET /stats` 的 `queued` 与 `oldest_queued_age_s`
- **额度控制**：用 `POST /admin/pause` 在临近周额度上限时主动停领
- **事件日志**：`logs/events.jsonl`，一行一个状态变更，字段 `ts/type/id/...`
  - 类型：`service.start|stop`、`job.created|claimed|done|retry|dead|reclaimed|canceled`、`runtime.pause`
- **清理**：内存里终态任务保留 10 分钟供客户端查询后自动删除；图片文件由人工/外部策略清理（本项目不做）

---

## 8. 已知限制

1. **重启丢任务**：`queued` 与 `processing` 全部丢失，客户端查不到 id 会得到 `404`。这是有意的取舍（无持久化需求）。若需要韧性，见「后续升级路径」。
2. **链式改图只有 10 分钟窗口**：终态任务 10 分钟后从内存 GC，父任务被删后子任务的 `parent` 内联成 `null`，worker 只能按 `PARENT_NOT_FOUND` 失败。要支撑长期改图链，需拉长父任务保留期或改回持久化。
3. **单实例**：内存队列无法跨进程共享，只能跑一个实例。
4. **无用户体系**：一个共享 token，所有客户端权限相同。
5. **无图片清理**：`public/` 会一直增长，需要外部 cron 或手动清。上传的 `up-*` 原图同样不会自动清理，且没有任何 TTL 或引用计数（改图链靠 `parent_job_id` 而非文件，无法自动判定可删）。
6. **`result_url` 是本服务地址，不是对象存储**：文件落在本地 `DATA_DIR`，靠 `/files/` 提供。worker 要把它当下一轮底图复用时，得知道本服务 base 地址，且 `FILES_REQUIRE_TOKEN=true` 时还要带 token。这是「不上 OSS」的必然代价。
7. **`FILES_REQUIRE_TOKEN` 是全局的**：关掉后连任务结果图也一起公开，无法单独只放开某张原图。
8. **暂停状态不持久**：重启后 `paused` 回到 `false`。

### 后续升级路径

出现以下任一信号，升级到 SQLite（单文件、零运维、标准库，**不是** Postgres）：

- 重启丢任务开始造成实际困扰
- 需要第二个 worker / 多机
- 需要按天按周统计额度消耗

内存结构与表结构几乎一一对应，迁移成本约一个下午。

---

## 9. 目录结构

```
muse-image-queue/
├── server.js              # 服务本体（路由 + 状态机 + 长轮询 + 租约回收）
├── openapi.json           # OpenAPI 3.0.3 接口规格（GET /openapi.json 对外提供）
├── package.json
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── examples/
│   ├── worker.js          # worker 示例（占位生成，可直接跑通链路）
│   └── client.js          # 客户端示例（提交 → 长轮询 → 下载）
├── scripts/
│   └── check-openapi.mjs  # 契约漂移检查（openapi.json vs 真实行为）
├── test/
│   └── smoke.mjs          # 冒烟测试（自起服务，24 项断言）
├── public/                # 图片输出目录（git 忽略）
└── logs/                  # events.jsonl（git 忽略）
```

---

## 10. 交接任务（给下一个 agent）

已完成：服务端全部接口、内存状态机、租约回收、幂等、围栏校验、暂停开关、JSONL 日志、Docker 化、冒烟测试（`node test/smoke.mjs` 24/24 通过）。

**待做，按优先级**：

1. **接入真实 Muse 生成**（`examples/worker.js` 的 `generate()`）
   - 用第二账号调用 Muse 画图，拿到图片
   - 立刻下载字节 → 写入 `DATA_DIR/<job_id>.png` → 返回 `result_path`
   - 注意：Muse 返回的是**临时链接**，必须落盘后再回写，不能直接存那个 URL
   - 失败分类映射到 `error_code`：
     - `quota_exhausted` → `retryable:true` 且**不计入 attempts**（需要服务端加一个 `no_attempt_penalty` 字段或在 worker 侧配合）
     - `timeout` / `upstream_5xx` → `retryable:true`
     - `content_blocked` / `bad_ref_url` → `retryable:false`（直接 dead）
2. **额度探测**：worker 每轮开始前检查本周剩余额度，接近阈值时自动 `POST /admin/pause`
3. **`result_url` 签名化**：改成带 `exp` + `sig` 的短期地址，或换预签名 S3
4. **图片清理 cron**：删除超过 N 天的 `public/*.png`，并同步清理终态任务
5. **测试补齐**：租约回收（用短 `LEASE_MS` 构造）、长轮询超时、并发领取、心跳续租
6. **可选的 SQLite 分支**：把 `Map` 换成表，接口保持不变

**改动前请先跑 `node test/smoke.mjs` 确认基线是绿的；改了接口再跑 `node scripts/check-openapi.mjs` 确认 `openapi.json` 没掉队。**

---

## 11. 快速验证（curl）

```bash
export Q=http://127.0.0.1:8787
export T="Authorization: Bearer $QUEUE_TOKEN"

# 投递
curl -s -H "$T" -H 'content-type: application/json' \
  -d '{"prompt":"一只戴围巾的橘猫","width":1024,"height":1536}' $Q/jobs

# 查状态（长轮询 30 秒）
curl -s -H "$T" "$Q/jobs/<job_id>?wait=30"

# worker 取活（长轮询 30 秒，没活返回 204）
curl -s -i -H "$T" "$Q/jobs/next?wait=30&worker_id=w1"

# 回写成功
curl -s -H "$T" -H 'content-type: application/json' \
  -d '{"worker_id":"w1","ok":true,"result_path":"/app/public/<job_id>.png"}' \
  $Q/jobs/<job_id>/result

# 下载图片
curl -s -H "$T" -o out.png $Q/files/<job_id>.png
```

## 12. 许可

MIT（`package.json` 标注；如需正式 LICENSE 文件请补一份）。
