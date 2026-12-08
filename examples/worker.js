/**
 * Worker 示例：长轮询取任务 -> 生成 -> 回写结果
 *
 * 这里的 generate() 只是占位实现（直接画一张纯色 PNG）。
 * 真实实现见 README「给下一个 agent 的任务」第 1 条：
 *   把 generate() 换成调用 Muse 第二账号的生成能力，
 *   然后把图片下载下来写到 DATA_DIR，返回相对路径。
 *
 * 用法：
 *   BASE=http://127.0.0.1:8787 QUEUE_TOKEN=xxx node examples/worker.js
 */

import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';
import zlib from 'node:zlib';
import crypto from 'node:crypto';

const BASE = process.env.BASE || 'http://127.0.0.1:8787';
const TOKEN = process.env.QUEUE_TOKEN || '';
const WORKER_ID = process.env.WORKER_ID || `worker-${crypto.randomUUID().slice(0, 8)}`;
const DATA_DIR = path.resolve(process.env.DATA_DIR || './public');
const WAIT = Number(process.env.WAIT || 30);       // 长轮询等待秒数
const MOCK_MS = Number(process.env.MOCK_MS || 1500); // 模拟生成耗时

if (!TOKEN) {
  console.error('缺少 QUEUE_TOKEN');
  process.exit(1);
}
fs.mkdirSync(DATA_DIR, { recursive: true });

const headers = { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json' };

// ------------------------------------------------------------ 占位「生成」

function crc32(buf) {
  let c = ~0;
  for (let i = 0; i < buf.length; i++) {
    c ^= buf[i];
    for (let k = 0; k < 8; k++) c = (c >>> 1) ^ (0xedb88320 & -(c & 1));
  }
  return ~c >>> 0;
}

function chunk(type, data) {
  const len = Buffer.alloc(4);
  len.writeUInt32BE(data.length);
  const body = Buffer.concat([Buffer.from(type, 'ascii'), data]);
  const crc = Buffer.alloc(4);
  crc.writeUInt32BE(crc32(body));
  return Buffer.concat([len, body, crc]);
}

/** 生成一张 512x512 的纯色 PNG，颜色由文本决定（仅用于跑通链路） */
function makePng(text) {
  const W = 512, H = 512;
  const h = crypto.createHash('sha256').update(text).digest();
  const [r, g, b] = [h[0], h[1], h[2]];
  const raw = Buffer.alloc((W * 3 + 1) * H);
  for (let y = 0; y < H; y++) {
    const off = y * (W * 3 + 1);
    raw[off] = 0; // filter: none
    for (let x = 0; x < W; x++) {
      const p = off + 1 + x * 3;
      raw[p] = (r + x >> 1) & 0xff;
      raw[p + 1] = (g + y >> 1) & 0xff;
      raw[p + 2] = b;
    }
  }
  const ihdr = Buffer.alloc(13);
  ihdr.writeUInt32BE(W, 0);
  ihdr.writeUInt32BE(H, 4);
  ihdr[8] = 8;  // bit depth
  ihdr[9] = 2;  // color type: truecolor
  return Buffer.concat([
    Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a]),
    chunk('IHDR', ihdr),
    chunk('IDAT', zlib.deflateSync(raw, { level: 6 })),
    chunk('IEND', Buffer.alloc(0)),
  ]);
}

async function generate(job) {
  // ==== TODO: 换成真实的 Muse 生成 ====
  // edit 任务同样是占位：真实实现需先下载底图（parent.result_url 或 source_image_url，
  // 按 README「底图来源解析」确定唯一来源），再连同 edit_prompt + preserve 一起交给改图能力。
  await new Promise((r) => setTimeout(r, MOCK_MS));
  const name = `${job.id}.png`;
  const abs = path.join(DATA_DIR, name);
  const bytes = makePng(job.edit_prompt || job.prompt || job.id);
  await fsp.writeFile(abs, bytes);
  return { resultPath: abs, sizeBytes: bytes.length, contentType: 'image/png' };
}

// ------------------------------------------------------------ 主循环

async function heartbeat(jobId) {
  const timer = setInterval(async () => {
    try {
      await fetch(`${BASE}/jobs/${jobId}/heartbeat`, {
        method: 'POST', headers, body: JSON.stringify({ worker_id: WORKER_ID }),
      });
    } catch { /* 网络抖动忽略，租约到期会被回收 */ }
  }, 60_000);
  timer.unref?.();
  return () => clearInterval(timer);
}

async function sendResult(jobId, payload) {
  const r = await fetch(`${BASE}/jobs/${jobId}/result`, {
    method: 'POST', headers, body: JSON.stringify({ worker_id: WORKER_ID, ...payload }),
  });
  if (!r.ok) {
    const t = await r.text();
    console.error(`[${WORKER_ID}] 回写失败 ${r.status}: ${t}`);
    return false;
  }
  return true;
}

async function loop() {
  console.log(`[${WORKER_ID}] polling ${BASE}/jobs/next (wait=${WAIT}s)`);
  for (;;) {
    let res;
    try {
      res = await fetch(`${BASE}/jobs/next?wait=${WAIT}&worker_id=${WORKER_ID}`, { headers });
    } catch (e) {
      console.error(`[${WORKER_ID}] 轮询失败: ${e.message}，3 秒后重试`);
      await new Promise((r) => setTimeout(r, 3000));
      continue;
    }

    if (res.status === 204) continue;                    // 没活，继续挂
    if (res.status === 503) {                            // 额度暂停
      console.log(`[${WORKER_ID}] 队列暂停中，10 秒后再试`);
      await new Promise((r) => setTimeout(r, 10_000));
      continue;
    }
    if (!res.ok) {
      console.error(`[${WORKER_ID}] 轮询异常 ${res.status}，5 秒后重试`);
      await new Promise((r) => setTimeout(r, 5000));
      continue;
    }

    const { job } = await res.json();
    const label = job.job_type === 'edit' ? job.edit_prompt : job.prompt;
    console.log(
      `[${WORKER_ID}] 领取 ${job.id} (${job.job_type}, attempts=${job.attempts}) `
      + `${String(label || '').slice(0, 40)}`,
    );

    const stopHeartbeat = await heartbeat(job.id);
    try {
      const out = await generate(job);
      await sendResult(job.id, {
        ok: true,
        result_path: out.resultPath,
        content_type: out.contentType,
        size_bytes: out.sizeBytes,
      });
      console.log(`[${WORKER_ID}] 完成 ${job.id} -> ${path.basename(out.resultPath)}`);
    } catch (e) {
      const retryable = e.retryable !== false;
      await sendResult(job.id, {
        ok: false,
        retryable,
        error_code: e.code || 'generate_failed',
        error_message: String(e.message || e).slice(0, 500),
      });
      console.error(`[${WORKER_ID}] 失败 ${job.id}: ${e.message}`);
    } finally {
      stopHeartbeat();
    }
  }
}

loop();
