/**
 * 客户端示例：投递任务 -> 长轮询等结果 -> 下载图片
 *
 * 用法：
 *   BASE=http://127.0.0.1:8787 QUEUE_TOKEN=xxx node examples/client.js "一只戴围巾的橘猫在窗台看雪"
 */

import fs from 'node:fs';
import fsp from 'node:fs/promises';
import path from 'node:path';

const BASE = process.env.BASE || 'http://127.0.0.1:8787';
const TOKEN = process.env.QUEUE_TOKEN || '';
const prompt = process.argv.slice(2).join(' ') || '一只戴围巾的橘猫在窗台看雪，日系动画风格';
const WAIT = Number(process.env.WAIT || 30);

if (!TOKEN) {
  console.error('缺少 QUEUE_TOKEN');
  process.exit(1);
}

const headers = { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json' };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function submit() {
  const r = await fetch(`${BASE}/jobs`, {
    method: 'POST',
    headers,
    body: JSON.stringify({
      prompt,
      width: 1024,
      height: 1024,
      idempotency_key: process.env.IDEM_KEY || undefined,
      params: { style: 'anime' },
    }),
  });
  if (!r.ok) throw new Error(`提交失败 ${r.status}: ${await r.text()}`);
  return r.json();
}

async function waitDone(jobId) {
  for (let i = 0; i < 60; i++) {
    const r = await fetch(`${BASE}/jobs/${jobId}?wait=${WAIT}`, { headers });
    if (!r.ok) throw new Error(`查询失败 ${r.status}: ${await r.text()}`);
    const job = await r.json();
    console.log(`  status=${job.status} attempts=${job.attempts}`);
    if (['done', 'dead', 'canceled'].includes(job.status)) return job;
    await sleep(1000);
  }
  throw new Error('等待超时');
}

async function download(job) {
  const url = `${BASE}${job.result_url}`;
  const r = await fetch(url, { headers });
  if (!r.ok) throw new Error(`下载失败 ${r.status}`);
  const buf = Buffer.from(await r.arrayBuffer());
  const out = path.join('downloads', `${job.id}.png`);
  await fsp.mkdir('downloads', { recursive: true });
  await fsp.writeFile(out, buf);
  return out;
}

(async () => {
  console.log(`提交: ${prompt}`);
  const { job_id, deduped } = await submit();
  console.log(`job_id=${job_id} deduped=${deduped}`);

  const job = await waitDone(job_id);
  if (job.status !== 'done') {
    console.error(`任务未成功: ${job.status} ${job.error_code || ''} ${job.error_message || ''}`);
    process.exit(2);
  }
  const file = await download(job);
  console.log(`已保存 ${file}`);
})();
