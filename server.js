/**
 * Muse 图片生成队列 · 单进程内存队列 + 长轮询
 *
 * 设计要点（详见 README.md）：
 *   - 零依赖：只用 node: 内置模块
 *   - 单进程内存状态：重启即丢任务（已知限制，见 README「已知限制」）
 *   - 长轮询替代 WebSocket：客户端与 worker 都是普通 HTTP 请求，断线重连 = 重发请求
 *   - 图片不经过本服务：worker 直接写到 DATA_DIR，队列只保存相对路径
 *   - 状态变更全部追加到 JSONL，用于事后排查（内存没有历史）
 *
 * 改图（job_type = 'edit'）：
 *   - 原图由客户端直传对象存储，队列只存 source_image_url，永不搬运图片
 *   - 连续改图用 parent_job_id 串成显式父子链，父任务永不被修改
 *   - 父任务摘要（parent 字段）内联在载荷里，worker 无需回头查询
 *   - 底图来源解析与冲突判定属于 worker 侧权威校验，队列只负责存字段
 *
 * 环境变量：
 *   PORT            监听端口，默认 8787
 *   HOST            监听地址，默认 127.0.0.1
 *   QUEUE_TOKEN     API 令牌（必填，/health 与 /files 除外）
 *   DATA_DIR        图片目录，默认 ./public
 *   LOG_DIR         日志目录，默认 ./logs
 *   MAX_QUEUE       队列积压上限，默认 200，超过则拒绝新任务（429）
 *   LEASE_MS        任务租约，默认 900000（15 分钟），超时自动回收
 *   MAX_WAIT_MS     长轮询上限，默认 60000（60 秒）
 *   DEFAULT_ATTEMPTS 默认最大尝试次数，默认 3
 *   FILES_REQUIRE_TOKEN 读取 /files/ 是否需要 token，默认 true（设为 false 则图片公开可读）
 *   PUBLIC_BASE_URL 上传后返回的绝对地址前缀，默认空（则用请求 Host 拼）
 *   UPLOAD_MAX_BYTES 上传体积上限（字节），默认 20971520（20 MB）
 */

import http from 'node:http';
import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import crypto from 'node:crypto';

// ---------------------------------------------------------------- 配置

const CFG = {
  port: Number(process.env.PORT || 8787),
  host: process.env.HOST || '127.0.0.1',
  token: process.env.QUEUE_TOKEN || '',
  dataDir: path.resolve(process.env.DATA_DIR || './public'),
  logDir: path.resolve(process.env.LOG_DIR || './logs'),
  maxQueue: Number(process.env.MAX_QUEUE || 200),
  leaseMs: Number(process.env.LEASE_MS || 15 * 60 * 1000),
  maxWaitMs: Number(process.env.MAX_WAIT_MS || 60_000),
  defaultAttempts: Number(process.env.DEFAULT_ATTEMPTS || 3),
  // 图片读访问是否需 token：默认 true，设成 'false' 才开放（改图底图需要 worker 免登录读取时才关）
  filesRequireToken: process.env.FILES_REQUIRE_TOKEN !== 'false',
  // 上传返回的绝对地址前缀；未配置时用请求头 Host 拼（隧道场景下即调用方自己能访问的地址）
  publicBaseUrl: (process.env.PUBLIC_BASE_URL || '').replace(/\/+$/, ''),
  uploadMaxBytes: Number(process.env.UPLOAD_MAX_BYTES || 20 * 1024 * 1024),
  idemTtlMs: 24 * 60 * 60 * 1000,
  backoffMs: [30_000, 120_000, 300_000], // 第 1/2/3 次失败后的等待
};

if (!CFG.token) {
  console.error('[fatal] 没有设置 QUEUE_TOKEN，拒绝启动（避免无鉴权暴露）');
  process.exit(1);
}

fs.mkdirSync(CFG.dataDir, { recursive: true });
fs.mkdirSync(CFG.logDir, { recursive: true });
const EVENT_LOG = path.join(CFG.logDir, 'events.jsonl');

/** OpenAPI 规格：启动时读一次进内存，缺失只告警不阻止服务启动（不能因为一份文档把队列干停） */
const OPENAPI = (() => {
  try {
    return JSON.parse(fs.readFileSync(new URL('./openapi.json', import.meta.url), 'utf8'));
  } catch (e) {
    console.error(`[warn] openapi.json 未加载，GET /openapi.json 不可用：${e.message}`);
    return null;
  }
})();

// ---------------------------------------------------------------- 内存状态

/** @type {Map<string, Job>} */
const jobs = new Map();
/** 待领取的 job id，按 (priority, created_at) 排序后取队首 */
const queue = [];
/** job_id -> Set<resolveFn>，长轮询挂起的连接 */
const jobWaiters = new Map();
/** worker 长轮询挂起者 */
const workerWaiters = new Set();
/** idempotency_key -> { jobId, expireAt } */
const idem = new Map();
/** 执行配额暂停（额度耗尽时用，worker 会拿到 204） */
const runtime = { paused: false, pausedReason: null, pausedUntil: null };

// ---------------------------------------------------------------- 工具

const now = () => Date.now();
const iso = (ms) => new Date(ms).toISOString();
const logEvent = (type, data) => {
  const line = JSON.stringify({ ts: iso(now()), type, ...data }) + '\n';
  fs.appendFile(EVENT_LOG, line, () => {});
};

function newId() {
  return crypto.randomUUID();
}

function httpError(res, status, code, message, extra = {}) {
  const body = JSON.stringify({ error: { code, message, ...extra } });
  res.writeHead(status, { 'content-type': 'application/json; charset=utf-8' });
  res.end(body);
}

function httpJson(res, status, payload) {
  const body = JSON.stringify(payload);
  res.writeHead(status, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body),
  });
  res.end(body);
}

async function readJsonBody(req, limit = 64 * 1024) {
  return new Promise((resolve, reject) => {
    let size = 0;
    const chunks = [];
    req.on('data', (c) => {
      size += c.length;
      if (size > limit) {
        reject(Object.assign(new Error('body too large'), { status: 413 }));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (!chunks.length) return resolve({});
      try {
        resolve(JSON.parse(Buffer.concat(chunks).toString('utf8')));
      } catch {
        reject(Object.assign(new Error('invalid json'), { status: 400 }));
      }
    });
    req.on('error', reject);
  });
}

function authOk(req) {
  const h = req.headers['authorization'] || '';
  const token = h.startsWith('Bearer ') ? h.slice(7) : '';
  if (token.length !== CFG.token.length) return false;
  return crypto.timingSafeEqual(Buffer.from(token), Buffer.from(CFG.token));
}

/** 裸二进制请求体读取，超过 limit 立即停止累积并报 413 */
async function readBinaryBody(req, limit) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let failed = false;
    req.on('data', (c) => {
      if (failed) return; // 超额后只丢弃，不再占用内存
      size += c.length;
      if (size > limit) {
        failed = true;
        reject(Object.assign(new Error(`上传体积超过上限 ${limit} 字节`), {
          status: 413, code: 'payload_too_large',
        }));
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => { if (!failed) resolve(Buffer.concat(chunks)); });
    req.on('error', (e) => { if (!failed) reject(e); });
  });
}

/** 上传后返回给调用方的绝对地址：PUBLIC_BASE_URL 优先，否则用请求 Host 拼 */
function absoluteUrl(req, relativePath) {
  if (CFG.publicBaseUrl) return CFG.publicBaseUrl + relativePath;
  const host = req.headers.host;
  if (!host) return relativePath;
  const proto = req.headers['x-forwarded-proto'] || 'http';
  return `${proto}://${host}${relativePath}`;
}

// ---------------------------------------------------------------- 任务核心

/** 结果路径 -> 对外可访问的 /files/ 地址；队列里只存路径，不存 URL */
const fileUrl = (resultPath) =>
  resultPath ? `/files/${encodeURIComponent(path.basename(resultPath))}` : null;

/**
 * 父任务摘要：把父任务的 id / 状态 / 结果地址内联给 worker。
 * 父任务已被 GC 或不存在时返回 null，worker 依据 parent_job_id 判 PARENT_NOT_FOUND。
 */
function parentSummary(parentId) {
  const p = jobs.get(parentId);
  if (!p) return null;
  return { job_id: p.id, status: p.status, result_url: fileUrl(p.result_path) };
}

function publicView(job) {
  return {
    job_id: job.id,
    id: job.id,
    job_type: job.job_type,
    status: job.status,
    prompt: job.prompt ?? null,
    edit_prompt: job.edit_prompt ?? null,
    source_image_url: job.source_image_url ?? null,
    ref_image_url: job.ref_image_url ?? null, // v1 历史别名，新任务不应再写
    parent_job_id: job.parent_job_id ?? null,
    parent: job.parent_job_id ? parentSummary(job.parent_job_id) : null,
    preserve: job.preserve ?? null,
    negative_prompt: job.negative_prompt ?? null,
    width: job.width ?? null,
    height: job.height ?? null,
    params: job.params ?? {},
    attempts: job.attempts,
    max_attempts: job.max_attempts,
    priority: job.priority,
    result_path: job.result_path ?? null,
    result_url: fileUrl(job.result_path),
    error_code: job.error_code ?? null,
    error_message: job.error_message ?? null,
    worker_id: job.worker_id ?? null,
    created_at: iso(job.created_at),
    started_at: job.started_at ? iso(job.started_at) : null,
    finished_at: job.finished_at ? iso(job.finished_at) : null,
    next_retry_at: job.next_retry_at ? iso(job.next_retry_at) : null,
  };
}

function wakeJob(id) {
  const set = jobWaiters.get(id);
  if (!set) return;
  const job = jobs.get(id);
  for (const resolve of set) resolve(job);
  jobWaiters.delete(id);
}

function wakeWorkers() {
  if (!workerWaiters.size) return;
  const pending = pickableJob();
  if (!pending) return;
  for (const resolve of workerWaiters) resolve(pending);
  workerWaiters.clear();
}

function pickableJob() {
  const t = now();
  // 按 (priority asc, created_at asc) 找第一个可领取的任务
  let best = null;
  for (const id of queue) {
    const j = jobs.get(id);
    if (!j || j.status !== 'queued') continue;
    if (j.next_retry_at && j.next_retry_at > t) continue;
    if (!best) best = j;
    else if (j.priority < best.priority) best = j;
    else if (j.priority === best.priority && j.created_at < best.created_at) best = j;
  }
  return best;
}

function removeFromQueue(id) {
  const i = queue.indexOf(id);
  if (i >= 0) queue.splice(i, 1);
}

function createJob(input) {
  const t = now();
  const job = {
    id: newId(),
    status: 'queued',
    job_type: input.job_type ?? 'generate',
    prompt: input.prompt ?? null,
    edit_prompt: input.edit_prompt ?? null,
    source_image_url: input.source_image_url ?? null,
    ref_image_url: input.ref_image_url ?? null,
    parent_job_id: input.parent_job_id ?? null,
    preserve: input.preserve ?? null,
    negative_prompt: input.negative_prompt ?? null,
    width: input.width ?? null,
    height: input.height ?? null,
    params: input.params ?? {},
    priority: Number.isFinite(input.priority) ? input.priority : 100,
    attempts: 0,
    max_attempts: Number.isFinite(input.max_attempts) ? input.max_attempts : CFG.defaultAttempts,
    created_at: t,
    started_at: null,
    finished_at: null,
    worker_id: null,
    lease_until: null,
    next_retry_at: null,
    result_path: null,
    result_url: null,
    error_code: null,
    error_message: null,
  };
  jobs.set(job.id, job);
  queue.push(job.id);
  logEvent('job.created', {
    id: job.id, job_type: job.job_type, priority: job.priority,
    prompt_len: (job.prompt || job.edit_prompt || '').length,
  });
  wakeWorkers();
  return job;
}

function claim(workerId) {
  const job = pickableJob();
  if (!job) return null;
  job.status = 'processing';
  job.worker_id = workerId;
  job.started_at = now();
  job.lease_until = now() + CFG.leaseMs;
  job.attempts += 1;
  removeFromQueue(job.id);
  logEvent('job.claimed', { id: job.id, worker_id: workerId, attempts: job.attempts });
  return job;
}

function backoffFor(attempts) {
  return CFG.backoffMs[Math.min(attempts - 1, CFG.backoffMs.length - 1)] ?? 300_000;
}

function settle(job, body) {
  if (body.ok === true) {
    if (!body.result_path) {
      return { error: ['bad_result', 'ok=true 时必须提供 result_path'] };
    }
    job.status = 'done';
    job.result_path = body.result_path;
    job.finished_at = now();
    job.worker_id = null;
    job.lease_until = null;
    logEvent('job.done', { id: job.id, result_path: body.result_path });
    wakeJob(job.id);
    return { ok: true };
  }

  const retryable = body.retryable === true;
  job.error_code = body.error_code || 'unknown';
  job.error_message = body.error_message || null;

  if (retryable && job.attempts < job.max_attempts) {
    job.status = 'queued';
    job.worker_id = null;
    job.lease_until = null;
    job.next_retry_at = now() + backoffFor(job.attempts);
    queue.push(job.id);
    logEvent('job.retry', {
      id: job.id, attempts: job.attempts, error_code: job.error_code,
      next_retry_at: iso(job.next_retry_at),
    });
    wakeJob(job.id);
    return { ok: true, status: 'queued' };
  }

  job.status = 'dead';
  job.finished_at = now();
  job.worker_id = null;
  job.lease_until = null;
  logEvent('job.dead', { id: job.id, attempts: job.attempts, error_code: job.error_code });
  wakeJob(job.id);
  return { ok: true, status: 'dead' };
}

/** 超时回收：processing 且租约过期 -> 回队或判死 */
function reclaimExpired() {
  const t = now();
  let changed = 0;
  for (const job of jobs.values()) {
    if (job.status !== 'processing') continue;
    if (!job.lease_until || job.lease_until > t) continue;
    const prevWorker = job.worker_id;
    job.worker_id = null;
    job.lease_until = null;
    if (job.attempts < job.max_attempts) {
      job.status = 'queued';
      job.next_retry_at = now() + backoffFor(job.attempts);
      queue.push(job.id);
      job.error_code = 'lease_expired';
      job.error_message = `worker ${prevWorker} 租约超时，已回收`;
      logEvent('job.reclaimed', { id: job.id, worker_id: prevWorker, attempts: job.attempts });
    } else {
      job.status = 'dead';
      job.finished_at = now();
      job.error_code = 'lease_expired';
      job.error_message = `worker ${prevWorker} 租约超时且重试耗尽`;
      logEvent('job.dead', { id: job.id, worker_id: prevWorker, reason: 'lease_expired' });
    }
    changed += 1;
    wakeJob(job.id);
  }
  if (changed) wakeWorkers();
  return changed;
}

/** 长轮询：等到 pred(job) 为真、任务变化、或超时 */
function waitForJob(id, waitMs, pred) {
  const job = jobs.get(id);
  if (!job || pred(job)) return Promise.resolve(job || null);
  return new Promise((resolve) => {
    let done = false;
    const finish = (v) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      const set = jobWaiters.get(id);
      if (set) {
        set.delete(finish);
        if (!set.size) jobWaiters.delete(id);
      }
      resolve(v);
    };
    const timer = setTimeout(() => finish(jobs.get(id) || null), waitMs);
    const set = jobWaiters.get(id) || new Set();
    set.add(finish);
    jobWaiters.set(id, set);
  });
}

/** worker 的长轮询：等到出现可领取任务或超时 */
function waitForWork(waitMs) {
  const ready = pickableJob();
  if (ready) return Promise.resolve(ready);
  return new Promise((resolve) => {
    let done = false;
    const finish = (v) => {
      if (done) return;
      done = true;
      clearTimeout(timer);
      workerWaiters.delete(finish);
      resolve(v);
    };
    const timer = setTimeout(() => finish(null), waitMs);
    const wrap = (job) => finish(job);
    workerWaiters.add(wrap);
  });
}

// ---------------------------------------------------------------- 任务字段校验

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const str = (v) => (typeof v === 'string' ? v.trim() : '');

/**
 * 只校验「字段形态」：类型枚举、必填、互斥、UUID 格式。
 * 不校验底图可达性、父任务是否存在与是否 done、source 与父结果是否一致——
 * 那些是 worker 领取后的权威校验（底图来源解析），队列一旦插手就变成第二个业务组件。
 *
 * 返回 { task } 或 { error: [code, message] }。
 */
function normalizeTask(body) {
  const jobType = body.job_type === undefined ? 'generate' : str(body.job_type);
  if (jobType !== 'generate' && jobType !== 'edit') {
    return { error: ['bad_job_type', 'job_type 只能是 generate 或 edit'] };
  }

  const prompt = str(body.prompt);
  const editPrompt = str(body.edit_prompt);
  const parentJobId = str(body.parent_job_id) || null;

  if (jobType === 'generate') {
    if (!prompt) return { error: ['bad_prompt', 'generate 任务 prompt 不能为空'] };
    if (editPrompt) return { error: ['invalid_task', 'generate 任务不能带 edit_prompt'] };
    if (parentJobId) return { error: ['invalid_task', 'generate 任务不能带 parent_job_id'] };
  } else if (!editPrompt) {
    // edit 的 prompt 可空：填了只作整体风格补充，不替代 edit_prompt
    return { error: ['bad_edit_prompt', 'edit 任务 edit_prompt 不能为空'] };
  }

  if (prompt.length > 4000) return { error: ['bad_prompt', 'prompt 超过 4000 字符'] };
  if (editPrompt.length > 4000) return { error: ['bad_edit_prompt', 'edit_prompt 超过 4000 字符'] };
  if (parentJobId && !UUID_RE.test(parentJobId)) {
    return { error: ['invalid_task', 'parent_job_id 必须是 UUID'] };
  }

  return {
    task: {
      job_type: jobType,
      prompt: prompt || null,
      edit_prompt: editPrompt || null,
      source_image_url: str(body.source_image_url) || null,
      ref_image_url: str(body.ref_image_url) || null,
      parent_job_id: parentJobId,
      preserve: str(body.preserve) || null,
      negative_prompt: str(body.negative_prompt) || null,
      width: Number.isFinite(body.width) ? body.width : null,
      height: Number.isFinite(body.height) ? body.height : null,
      params: body.params && typeof body.params === 'object' && !Array.isArray(body.params)
        ? body.params : {},
      priority: body.priority,
      max_attempts: body.max_attempts,
    },
  };
}

// ---------------------------------------------------------------- 上传（替代对象存储）

const PNG_MAGIC = Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]);

/**
 * 按魔数识别图片类型，只认 PNG / JPEG / WebP。
 * 不看 Content-Type：客户端声明的 MIME 不可信，也不做解码（不验证图片是否完整）。
 */
function detectImage(buf) {
  if (buf.length >= 8 && buf.subarray(0, 8).equals(PNG_MAGIC)) {
    return { ext: '.png', mime: 'image/png' };
  }
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) {
    return { ext: '.jpg', mime: 'image/jpeg' };
  }
  if (buf.length >= 12 && buf.subarray(0, 4).toString('ascii') === 'RIFF'
    && buf.subarray(8, 12).toString('ascii') === 'WEBP') {
    return { ext: '.webp', mime: 'image/webp' };
  }
  return null;
}

// ---------------------------------------------------------------- 静态文件

const MIME = {
  '.png': 'image/png', '.jpg': 'image/jpeg', '.jpeg': 'image/jpeg',
  '.webp': 'image/webp', '.gif': 'image/gif', '.avif': 'image/avif',
};

async function serveFile(req, res, name) {
  const safe = path.basename(decodeURIComponent(name));
  const full = path.join(CFG.dataDir, safe);
  if (!full.startsWith(CFG.dataDir)) return httpError(res, 400, 'bad_path', '非法路径');
  try {
    const stat = await fsp.stat(full);
    if (!stat.isFile()) return httpError(res, 404, 'not_found', '文件不存在');
    res.writeHead(200, {
      'content-type': MIME[path.extname(safe).toLowerCase()] || 'application/octet-stream',
      'content-length': stat.size,
      'cache-control': 'private, max-age=3600',
    });
    fs.createReadStream(full).pipe(res);
  } catch {
    httpError(res, 404, 'not_found', '文件不存在');
  }
}

// ---------------------------------------------------------------- 路由

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const { pathname } = url;
  const method = req.method || 'GET';

  try {
    // 健康检查不鉴权，方便探针
    if (pathname === '/health' && method === 'GET') {
      return httpJson(res, 200, {
        ok: true, paused: runtime.paused, queued: queue.length,
        processing: countBy('processing'), uptime_s: Math.round(process.uptime()),
      });
    }

    // 接口规格不鉴权：第三方 agent 在拿到 token 之前就要能读到
    // 两个路径等价，`/.well-known/openapi.json` 是给自动发现工具用的
    if ((pathname === '/openapi.json' || pathname === '/.well-known/openapi.json')
      && method === 'GET') {
      if (!OPENAPI) return httpError(res, 404, 'not_found', 'openapi.json 未随服务部署');
      return httpJson(res, 200, OPENAPI);
    }

    // 图片静态访问：文件名本身是 UUID，不可枚举；FILES_REQUIRE_TOKEN=false 时允许匿名读
    if (pathname.startsWith('/files/')) {
      if (CFG.filesRequireToken && !authOk(req)) {
        return httpError(res, 401, 'unauthorized', '缺少或错误的 token');
      }
      return serveFile(req, res, pathname.slice('/files/'.length));
    }

    if (!authOk(req)) return httpError(res, 401, 'unauthorized', '缺少或错误的 token');

    // ---- 生产者：上传原图（改图底图的入池口，替代对象存储）
    // 裸二进制 body + Content-Type: image/*；不支持 multipart/form-data
    if (pathname === '/uploads' && method === 'POST') {
      let buf;
      try {
        buf = await readBinaryBody(req, CFG.uploadMaxBytes);
      } catch (err) {
        if (err.status === 413) {
          res.setHeader('connection', 'close');
          return httpError(res, 413, 'payload_too_large', err.message);
        }
        throw err;
      }

      const kind = detectImage(buf);
      if (!kind) {
        return httpError(res, 400, 'not_image',
          '只接受 PNG / JPEG / WebP 的裸二进制，不支持 multipart/form-data');
      }

      const name = `up-${newId()}${kind.ext}`;
      const absPath = path.join(CFG.dataDir, name);
      await fsp.writeFile(absPath, buf);
      logEvent('file.uploaded', { name, size_bytes: buf.length, content_type: kind.mime });
      return httpJson(res, 201, {
        name,
        url: absoluteUrl(req, `/files/${encodeURIComponent(name)}`),
        path: absPath,
        size_bytes: buf.length,
        content_type: kind.mime,
        requires_token: CFG.filesRequireToken,
      });
    }

    // ---- 生产者：投递任务
    if (pathname === '/jobs' && method === 'POST') {
      const body = await readJsonBody(req);

      if (runtime.paused) {
        return httpError(res, 503, 'paused', runtime.pausedReason || '队列已暂停', {
          paused_until: runtime.pausedUntil,
        });
      }
      if (queue.length >= CFG.maxQueue) {
        return httpError(res, 429, 'queue_full', '队列积压已满，请稍后重试', {
          queued: queue.length, limit: CFG.maxQueue,
        });
      }
      const task = normalizeTask(body);
      if (task.error) return httpError(res, 400, task.error[0], task.error[1]);

      // 幂等
      const key = typeof body.idempotency_key === 'string' ? body.idempotency_key.slice(0, 200) : null;
      if (key) {
        const hit = idem.get(key);
        if (hit && hit.expireAt > now()) {
          const exist = jobs.get(hit.jobId);
          if (exist) {
            return httpJson(res, 200, { job_id: exist.id, status: exist.status, deduped: true });
          }
        }
      }

      const job = createJob(task.task);
      if (key) idem.set(key, { jobId: job.id, expireAt: now() + CFG.idemTtlMs });
      return httpJson(res, 201, { job_id: job.id, status: job.status, deduped: false });
    }

    // ---- worker：领取任务（长轮询）
    if (pathname === '/jobs/next' && method === 'GET') {
      const workerId = (url.searchParams.get('worker_id') || '').slice(0, 80) || 'worker-unknown';
      const waitMs = Math.min(Number(url.searchParams.get('wait') || 30) * 1000, CFG.maxWaitMs);
      if (runtime.paused) {
        return httpError(res, 503, 'paused', runtime.pausedReason || '队列已暂停');
      }
      const job = await waitForWork(waitMs);
      if (!job) {
        res.writeHead(204);
        return res.end();
      }
      const claimed = claim(workerId);
      if (!claimed) {
        res.writeHead(204);
        return res.end();
      }
      return httpJson(res, 200, { job: publicView(claimed), lease_ms: CFG.leaseMs });
    }

    // ---- worker：心跳（长任务续租）
    const hb = pathname.match(/^\/jobs\/([0-9a-f-]{36})\/heartbeat$/);
    if (hb && method === 'POST') {
      const job = jobs.get(hb[1]);
      if (!job) return httpError(res, 404, 'not_found', '任务不存在');
      const body = await readJsonBody(req);
      if (job.status !== 'processing' || job.worker_id !== body.worker_id) {
        return httpError(res, 409, 'not_owner', '任务不在你手上', { status: job.status });
      }
      job.lease_until = now() + CFG.leaseMs;
      return httpJson(res, 200, { ok: true, lease_until: iso(job.lease_until) });
    }

    // ---- worker：回写结果（带围栏校验）
    const rs = pathname.match(/^\/jobs\/([0-9a-f-]{36})\/result$/);
    if (rs && method === 'POST') {
      const job = jobs.get(rs[1]);
      if (!job) return httpError(res, 404, 'not_found', '任务不存在');
      const body = await readJsonBody(req);
      // 围栏：只有当前持有者能回写，避免租约被回收后旧 worker 覆盖结果
      if (job.status !== 'processing' || job.worker_id !== body.worker_id) {
        return httpError(res, 409, 'stale_worker', '任务已被回收或不属于该 worker', {
          status: job.status, owner: job.worker_id,
        });
      }
      const r = settle(job, body);
      if (r.error) return httpError(res, 400, r.error[0], r.error[1]);
      return httpJson(res, 200, { job_id: job.id, status: job.status });
    }

    // ---- 生产者：查状态（长轮询）
    const gs = pathname.match(/^\/jobs\/([0-9a-f-]{36})$/);
    if (gs && method === 'GET') {
      const waitMs = Math.min(Number(url.searchParams.get('wait') || 0) * 1000, CFG.maxWaitMs);
      const terminal = (j) => ['done', 'dead', 'canceled'].includes(j.status);
      const job = waitMs > 0 ? await waitForJob(gs[1], waitMs, terminal) : jobs.get(gs[1]);
      if (!job) return httpError(res, 404, 'not_found', '任务不存在或已因重启丢失');
      return httpJson(res, 200, publicView(job));
    }

    // ---- 生产者：取消（仅 queued 可取消）
    const cs = pathname.match(/^\/jobs\/([0-9a-f-]{36})\/cancel$/);
    if (cs && method === 'POST') {
      const job = jobs.get(cs[1]);
      if (!job) return httpError(res, 404, 'not_found', '任务不存在');
      if (job.status !== 'queued') {
        return httpError(res, 409, 'not_cancelable', `当前状态 ${job.status} 不可取消`, {
          status: job.status,
        });
      }
      job.status = 'canceled';
      job.finished_at = now();
      removeFromQueue(job.id);
      logEvent('job.canceled', { id: job.id });
      wakeJob(job.id);
      return httpJson(res, 200, { job_id: job.id, status: 'canceled' });
    }

    // ---- 运维：统计
    if (pathname === '/stats' && method === 'GET') {
      const oldest = queue
        .map((id) => jobs.get(id))
        .filter((j) => j && j.status === 'queued')
        .sort((a, b) => a.created_at - b.created_at)[0];
      return httpJson(res, 200, {
        queued: queue.length,
        processing: countBy('processing'),
        done: countBy('done'),
        dead: countBy('dead'),
        canceled: countBy('canceled'),
        oldest_queued_age_s: oldest ? Math.round((now() - oldest.created_at) / 1000) : null,
        paused: runtime.paused,
      });
    }

    // ---- 运维：暂停/恢复（额度耗尽时用）
    if (pathname === '/admin/pause' && method === 'POST') {
      const body = await readJsonBody(req);
      runtime.paused = body.paused !== false;
      runtime.pausedReason = body.reason || null;
      runtime.pausedUntil = body.until || null;
      logEvent('runtime.pause', { paused: runtime.paused, reason: runtime.pausedReason });
      return httpJson(res, 200, { paused: runtime.paused });
    }

    return httpError(res, 404, 'no_route', `未知接口 ${method} ${pathname}`);
  } catch (err) {
    const status = err.status || 500;
    return httpError(res, status, 'internal', String(err.message || err));
  }
});

function countBy(status) {
  let n = 0;
  for (const j of jobs.values()) if (j.status === status) n += 1;
  return n;
}

// ---------------------------------------------------------------- 定时任务

const reclaimer = setInterval(() => {
  reclaimExpired();
  // 清理过期幂等键与终态任务（保留 10 分钟给客户端查询）
  const t = now();
  for (const [k, v] of idem) if (v.expireAt < t) idem.delete(k);
  for (const [id, j] of jobs) {
    if (['done', 'dead', 'canceled'].includes(j.status) && j.finished_at && t - j.finished_at > 10 * 60 * 1000) {
      jobs.delete(id);
    }
  }
}, 5_000);
reclaimer.unref?.();

// ---------------------------------------------------------------- 启停

server.listen(CFG.port, CFG.host, () => {
  console.log(`[muse-image-queue] listening on http://${CFG.host}:${CFG.port}`);
  console.log(`[muse-image-queue] data=${CFG.dataDir} logs=${EVENT_LOG}`);
  logEvent('service.start', { port: CFG.port, host: CFG.host });
});

function shutdown(sig) {
  console.log(`[muse-image-queue] ${sig} received, shutting down`);
  logEvent('service.stop', { signal: sig });
  server.close(() => process.exit(0));
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on('SIGTERM', () => shutdown('SIGTERM'));
process.on('SIGINT', () => shutdown('SIGINT'));
