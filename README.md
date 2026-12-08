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

所有接口（除 `/health`）都需要请求头：

```
Authorization: Bearer $QUEUE_TOKEN
Content-Type: application/json
```

### `POST /jobs` — 投递任务

```json
{
  "prompt": "一只戴围巾的橘猫在窗台看雪",
  "negative_prompt": null,
  "ref_image_url": null,
  "width": 1024,
  "height": 1536,
  "params": { "style": "anime" },
  "priority": 100,
  "max_attempts": 3,
  "idempotency_key": "user-123-20261207-001"
}
```

| 字段 | 必填 | 说明 |
|---|---|---|
| `prompt` | ✅ | 非空，≤ 4000 字符 |
| `priority` | – | 数值**越小越优先**，默认 100 |
| `max_attempts` | – | 默认 3（含首次） |
| `idempotency_key` | – | 24 小时内同 key 只建一个任务 |

返回 `201`：`{ "job_id": "...", "status": "queued", "deduped": false }`
幂等命中返回 `200` + `deduped: true`。

错误：`400 bad_prompt` / `413` body 过大 / `429 queue_full`（积压达 `MAX_QUEUE`）/ `503 paused`。

### `GET /jobs/:id?wait=30` — 查状态（长轮询）

`wait` 为等待秒数（上限 `MAX_WAIT_MS`，默认 60）。命中 `done/dead/canceled` 立即返回，否则挂起至超时。

返回 `200`：

```json
{
  "id": "…", "status": "done", "attempts": 1, "max_attempts": 3,
  "result_path": "/app/public/<job_id>.png",
  "result_url": "/files/<job_id>.png",
  "error_code": null, "error_message": null,
  "created_at": "…", "started_at": "…", "finished_at": "…", "next_retry_at": null
}
```

### `GET /jobs/next?wait=30&worker_id=w1` — 领取任务（worker 专用）

有活立即返回 `200 { job, lease_ms }` 并把任务置为 `processing`；没活挂起，超时返回 **`204 No Content`**。
暂停中返回 `503 paused`。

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

### `GET /files/:name` — 取图片

文件名是 UUID，不可枚举；仍要求 token。支持 `png/jpg/webp/gif/avif`。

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
| `bad_prompt` / `bad_result` | 400 | 客户端改参数重投 |
| `unauthorized` | 401 | 检查 token |
| `not_found` | 404 | 任务不存在（可能因重启丢失） |
| `stale_worker` / `not_owner` | 409 | worker 丢弃本次结果，不要重试回写 |
| `not_cancelable` | 409 | 状态已不可取消 |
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
| `DATA_DIR` | `./public` | 图片目录 |
| `LOG_DIR` | `./logs` | 事件日志目录 |
| `MAX_QUEUE` | 200 | 积压上限，超过拒绝新任务 |
| `LEASE_MS` | 900000 | 租约时长（15 分钟） |
| `MAX_WAIT_MS` | 60000 | 长轮询上限 |
| `DEFAULT_ATTEMPTS` | 3 | 默认最大尝试次数 |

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
2. **单实例**：内存队列无法跨进程共享，只能跑一个实例。
3. **无用户体系**：一个共享 token，所有客户端权限相同。
4. **无图片清理**：`public/` 会一直增长，需要外部 cron 或手动清。
5. **`result_url` 无签名/时效**：目前只靠随机 UUID 文件名 + token 保护；对公网暴露前应改为预签名 URL。
6. **暂停状态不持久**：重启后 `paused` 回到 `false`。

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
├── package.json
├── Dockerfile
├── docker-compose.yml
├── .env.example
├── examples/
│   ├── worker.js          # worker 示例（占位生成，可直接跑通链路）
│   └── client.js          # 客户端示例（提交 → 长轮询 → 下载）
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

**改动前请先跑 `node test/smoke.mjs` 确认基线是绿的。**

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
