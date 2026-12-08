# AGENTS.md — muse-image-queue

给后续 agent 的工作手册。**README.md 是设计文档（背景/取舍/契约），本文件是实现事实（代码结构/约束/坑）**；两者冲突时以代码为准，并顺手修 README。

## 1. 这是什么

Muse 出图的异步任务队列：单进程、内存队列、HTTP 长轮询、**零第三方依赖**。

- `client` 投递 prompt → 拿 `job_id` → 长轮询等 `done` → 按 `result_url` 取图
- `worker` 长轮询领取任务 → 调 Muse 生成 → **自己**把字节写入 `DATA_DIR` → 回写相对路径
- 图片**不经过**本服务，队列里只有路径；状态全在内存，重启即丢（设计取舍，不要"顺手加持久化"）

## 2. 技术栈与硬约束

- Node **≥20**，`"type": "module"`，ESM 写法，只用 `node:` 内置模块
- **不加依赖**：`package.json` 没有任何 dependencies，`node:http` 手写路由。想引入 Express/Redis/WS 前先读 README 第 2 节的选型结论并征求用户同意
- 无框架、无 ORM、无数据库；`server.js` 是单文件服务本体（~589 行），不要拆成多文件除非用户要求
- 注释、日志、文档一律中文；标识符/命令/报错保持原文
- `QUEUE_TOKEN` 缺失时**故意** `process.exit(1)`（避免无鉴权暴露），不要改成默认空 token 放行
- 时间一律毫秒时间戳内部存储，出口用 `iso()` 转 RFC3339

## 3. 命令

```bash
cp .env.example .env          # 必填 QUEUE_TOKEN；.env 已 gitignore，禁止提交
node server.js                # 默认 127.0.0.1:8787
node examples/worker.js       # 占位生成（纯色 PNG），可跑通整链
node examples/client.js "一只猫在打网球"
docker compose up -d --build  # 端口只绑 127.0.0.1:8787

node test/smoke.mjs           # 冒烟测试：自起 server、24 项断言、跑完自清
node scripts/check-openapi.mjs # 契约漂移检查：openapi.json 与真实响应是否一致
```

- `test/smoke.mjs` 是**行为基线**，跑 `node` 而非任何框架，退出码 0 = 绿
- `scripts/check-openapi.mjs` 是**文档一致性 lint**（不是测试）：自起临时服务，验证文档里的每个
  path+method 真实存在、真实任务响应的字段集与 `Job` schema 完全相等、可写字段都原值回显。
  改了 `publicView` / 路由 / 提交校验，**必须**跑它
- 两者都自包含（随机端口、临时 `DATA_DIR`/`LOG_DIR`），可反复跑，无需先起服务
- **本项目不是 Rust 工程**：不涉及服务器 B 编译；但"禁止自作主张加测试/加功能"的规则仍然适用

## 4. 代码地图（`server.js`，按出现顺序）

| 位置 | 职责 |
|---|---|
| `CFG` | 全部环境变量收敛处，读 `process.env` 只在这里；新增配置项加这里 + `.env.example` + README 环境变量表 + `openapi.json`（若影响接口） |
| `readBinaryBody` / `detectImage` / `absoluteUrl` | 上传链路：读裸二进制（超额即停）、按魔数识别 PNG/JPEG/WebP、拼绝对地址（`PUBLIC_BASE_URL` 优先，否则 Host + `X-Forwarded-Proto`） |
| `jobs` / `queue` / `jobWaiters` / `workerWaiters` / `idem` / `runtime` | 全部内存状态。**没有别的可变状态**，新增状态加在这块 |
| `logEvent` | 唯一写 `logs/events.jsonl` 的入口，一行一个 JSON，`ts/type/...` |
| `httpError` / `httpJson` / `readJsonBody` / `authOk` | HTTP 基础设施；body 上限 64 KiB；`authOk` 用 `timingSafeEqual`（先比长度再比字节） |
| `publicView` / `fileUrl` / `parentSummary` | 对外 JSON 形状的**唯一**定义，新增字段加这里（内部字段不直接外泄）。`fileUrl` 把 `result_path` 转成 `/files/` 地址；`parentSummary` 把父任务摘要内联成 `parent` 字段 |
| `normalizeTask` | 提交时的字段形态校验（类型枚举、必填、互斥、`parent_job_id` 为 UUID），返回 `{task}` 或 `{error:[code,msg]}`。**只校验形态，不碰底图可达性/父任务状态** |
| `wakeJob` / `wakeWorkers` / `pickableJob` / `removeFromQueue` | 长轮询唤醒与调度选择 |
| `createJob` / `claim` / `backoffFor` / `settle` / `reclaimExpired` | 状态机核心（见第 5 节） |
| `waitForJob` / `waitForWork` | 两个长轮询挂起器，按时 `resolve`、清理自身 waiter |
| `serveFile` | `/files/:name`；`path.basename` 后拼 `DATA_DIR`，`MIME` 白名单 |
| `http.createServer` 块 | 路由：手写 `pathname ===` 全等 + `pathname.match(/^\/jobs\/([0-9a-f-]{36})\/(...)$/)`，**没有路由框架**。`/openapi.json` 与 `/.well-known/openapi.json` 和 `/health` 一样在鉴权之前处理 |
| `OPENAPI` | 启动时读一次 `openapi.json` 进内存，缺失只告警不阻止启动；**改了接口必须同步改 `openapi.json`** |
| `scripts/check-openapi.mjs` | 不在服务进程里，是开发期 lint；它读 `publicView` 的运行时输出做比对，所以只能抓「代码变了文档没变」 |
| `reclaimer` | `setInterval` 5s：回收过期租约 + 清幂等键 + 清 10 分钟前的终态任务 |
| `shutdown` | SIGTERM/SIGINT 优雅退出，3s 兜底强杀 |

## 5. 必须守住的不变量

改任何一处都要保证这些成立：

1. **状态机**只有 `queued / processing / done / dead / canceled` 五态。合法迁移：`queued→processing|canceled`、`processing→done|queued(重试)|dead`、`queued(重试)→processing`。
2. **回写围栏**：`POST /jobs/:id/result` 与 `/heartbeat` 必须校验 `status === 'processing' && worker_id === body.worker_id`，否则 409。删掉这段等于允许被回收的旧 worker 覆盖别人的结果。
3. **重试退避** `CFG.backoffMs = [30s, 120s, 300s]`，第 n 次失败用 `backoffFor(attempts)`；`retryable` 且 `attempts < max_attempts` 才回队，否则 `dead`。
4. **租约**：领取即写 `lease_until = now + LEASE_MS`；回收条件 `status==='processing' && lease_until < now`；`error_code = 'lease_expired'`。
5. **调度顺序**：`(priority asc, created_at asc)`，priority **越小越优先**，默认 100。`queue` 是 id 数组，`pickableJob()` 跳过 `status !== 'queued'` 以及 `next_retry_at > now` 的项。
6. **配额**：`queue.length >= MAX_QUEUE` → 429 `queue_full`；`runtime.paused` → 投递 503 `paused`、worker 领取 503 `paused`。暂停只影响入口，**不动队列里的任务**。
7. **错误体形状固定**：`{ error: { code, message, ...extra } }`；错误码表见 README 第 5 节，新增码要同步那张表。
8. **免鉴权白名单只有三个**：`/health`、`/openapi.json`、`/.well-known/openapi.json`。其余（含 `/files/`、`POST /uploads`）默认全部要 `Authorization: Bearer`。唯一例外是 `FILES_REQUIRE_TOKEN=false` 时 `/files/` 开放读；**上传写入永远要 token**。
9. **上传只收裸二进制**：`POST /uploads` 按**魔数**识别 PNG/JPEG/WebP，不信 `Content-Type`；不支持 `multipart/form-data`；`UPLOAD_MAX_BYTES` 超额先停止累积再报 413。落盘名为 `up-<uuid>.<ext>`，与结果图同目录、同走 `/files/`。
10. **图片只落盘不缓存字节**：队列里绝不出现 base64/binary；`result_path` 是 worker 侧路径，`result_url` 由 `publicView` 用 `basename` 生成。
11. **每个状态变更都 `logEvent` 一行**——内存没有历史，`events.jsonl` 是唯一排查依据。
12. **`job_type` 是唯一分叉点**：`generate` 要求 `prompt` 非空、禁带 `edit_prompt`/`parent_job_id`；`edit` 要求 `edit_prompt` 非空、`prompt` 可空。这两个互斥约束是接口契约的一部分，改前先看 README 字段表。
13. **底图来源解析不属于队列**：`parent_job_id` 是否存在且 `done`、`source_image_url` 与父结果是否一致（`SOURCE_CONFLICT`）、原图能否下载，全部是 worker 领取后的权威校验。队列只负责把字段存住并原样交给 worker，**一旦开始查这些就变成了第二个业务组件**。
14. **`parent` 字段内联父任务摘要**，父任务被 GC 或不存在时也是 `null`，worker 靠 `parent_job_id` 非空但 `parent === null` 判 `PARENT_NOT_FOUND`。

## 6. 已知坑（读代码时会踩到的）

- `waitForWork` 先 resolve 出一个 pending job，handler 才调 `claim()` 重新挑选。多 worker 并发时可能 resolve 的任务已被别人领走 → 该请求返回 204，但队列里其实还有活。不改调度模型的前提下属可接受。
- `waitForJob` 的实际语义是"**任意状态变更即唤醒 + 超时兜底**"，不是严格等 `pred` 为真：`wakeJob` 直接把当前 job 交出去。因此 `GET /jobs/:id?wait=N` 可能提前返回 `queued`（例如刚回队等待退避）——这是特性，别当成 bug 改掉；客户端要自己循环。
- `waitForWork` 里 `finish` 调 `workerWaiters.delete(finish)`，但入队的是 `wrap`，超时的 waiter 会残留到下一次 `wakeWorkers()` 的 `clear()`（残留项的 `finish` 有 `done` 保护，不会重复 resolve）。
- 终态任务 10 分钟后从 `jobs` 删除，之后 `GET /jobs/:id` 返回 `404 任务不存在或已因重启丢失`——与"重启丢失"是同一个错误码，无法区分。**这也是链式改图只有 10 分钟窗口的根源**：父任务被 GC 后 `parent` 内联为 `null`。
- `prompt` 在 edit 任务里是 `null`，任何拼字符串/日志的地方都要防 `null`（`examples/worker.js` 的 mock 已加保护）。
- job id 路由正则写死 UUID `[0-9a-f-]{36}`，自造 id 格式会直接 404。
- `public/*` 被 gitignore（保留 `!public/.gitkeep`），`logs/`、`.env` 同样忽略。**禁止提交任何配置文件或生成物**。
- `docker-compose.yml` 里 `.env` 用 `required: false`（缺文件 compose 也能过），缺 token 由服务自己拒绝启动——这是刻意设计，别改回 `env_file: .env`。

## 7. 待办（README 第 10 节是唯一权威清单）

按优先级，**未获用户授权不要自己挑着做**：

1. `examples/worker.js` 的 `generate()` 接入真实 Muse 生成：立即下载临时链接字节 → 写 `DATA_DIR/<job_id>.png` → 回写相对路径。错误分类映射：`quota_exhausted`（需服务端配合"不计 attempts"）、`timeout`/`upstream_5xx` 可重试、`content_blocked`/`bad_ref_url` 不可重试。
2. 额度探测 + 自动 `POST /admin/pause`
3. `result_url` 签名化 / 预签名
4. `public/` 图片清理 cron
5. 测试补齐（租约回收、长轮询超时、并发领取、心跳续租）
6. 可选 SQLite 分支（`Map` 换表，接口不变）

## 8. 工作方式

- 改接口 = 同时改 `publicView` / README 契约 / `openapi.json` / `test/smoke.mjs` 对应断言，四处一起动。`openapi.json` 不是装饰品，是第三方的唯一契约来源
- 验证只跑 `node test/smoke.mjs`；**不要**新增测试文件或测试框架，除非用户明确要求
- 不写兜底逻辑、不加"顺手"的重构、不引入新依赖、不动 git 历史
- 提交信息用中文前缀：`[✨ feat ]` `[🐞 fix ]` `[🔧 chore]` 等
