/**
 * 冒烟测试：自己拉起 server.js，跑完一整条链路后关掉。
 *   node test/smoke.mjs
 * 退出码 0 = 全部通过。
 */

import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const TOKEN = 'smoke-token-' + Math.random().toString(36).slice(2);
const PORT = 18000 + Math.floor(Math.random() * 1000);
const BASE = `http://127.0.0.1:${PORT}`;
const TMP = fs.mkdtempSync(path.join(os.tmpdir(), 'miq-'));

let pass = 0, fail = 0;
const check = (name, cond, extra = '') => {
  if (cond) { pass++; console.log(`  ✅ ${name}`); }
  else { fail++; console.log(`  ❌ ${name} ${extra}`); }
};

const H = { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json' };
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const child = spawn(process.execPath, [path.resolve('server.js')], {
  env: {
    ...process.env,
    PORT: String(PORT),
    HOST: '127.0.0.1',
    QUEUE_TOKEN: TOKEN,
    DATA_DIR: path.join(TMP, 'public'),
    LOG_DIR: path.join(TMP, 'logs'),
    MAX_QUEUE: '50',
  },
  stdio: ['ignore', 'pipe', 'pipe'],
});
child.stdout.on('data', () => {});
child.stderr.on('data', (d) => process.stderr.write('[server] ' + d));

async function waitUp() {
  for (let i = 0; i < 50; i++) {
    try {
      const r = await fetch(`${BASE}/health`);
      if (r.ok) return;
    } catch {}
    await sleep(200);
  }
  throw new Error('server 没起来');
}

const j = async (method, p, body) => {
  const r = await fetch(BASE + p, { method, headers: H, body: body ? JSON.stringify(body) : undefined });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = text; }
  return { status: r.status, data };
};

try {
  await waitUp();
  console.log('\n== 1. 健康检查 & 鉴权 ==');
  let r = await fetch(`${BASE}/health`);
  check('GET /health 免鉴权返回 200', r.status === 200);

  r = await fetch(`${BASE}/jobs`, { method: 'POST', body: '{}' });
  check('无 token 提交返回 401', r.status === 401);

  console.log('\n== 2. 投递与幂等 ==');
  const sub = await j('POST', '/jobs', { prompt: '测试用橘猫', idempotency_key: 'k-1' });
  check('提交返回 201', sub.status === 201, JSON.stringify(sub.data));
  const jobId = sub.data?.job_id;
  const dup = await j('POST', '/jobs', { prompt: '测试用橘猫', idempotency_key: 'k-1' });
  check('相同幂等键不重复建任务', dup.data?.job_id === jobId && dup.data?.deduped === true);

  const bad = await j('POST', '/jobs', { prompt: '   ' });
  check('空 prompt 返回 400', bad.status === 400);

  console.log('\n== 3. 领取任务 ==');
  let next = await j('GET', '/jobs/next?wait=2&worker_id=w1');
  check('worker 领到任务', next.status === 200 && next.data.job?.id === jobId, JSON.stringify(next.data));
  check('状态变为 processing', next.data?.job?.status === 'processing');
  check('attempts 记为 1', next.data?.job?.attempts === 1);

  console.log('\n== 4. 围栏校验 ==');
  const steal = await j('POST', `/jobs/${jobId}/result`, {
    worker_id: 'hacker', ok: true, result_path: '/tmp/x.png',
  });
  check('非持有者回写被拒 409', steal.status === 409, JSON.stringify(steal.data));

  console.log('\n== 5. 回写成功与取图 ==');
  const file = path.join(TMP, 'public', `${jobId}.png`);
  fs.writeFileSync(file, Buffer.from([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 0, 0, 0, 0]));
  const ok = await j('POST', `/jobs/${jobId}/result`, {
    worker_id: 'w1', ok: true, result_path: file, content_type: 'image/png', size_bytes: 16,
  });
  check('回写成功', ok.status === 200 && ok.data.status === 'done', JSON.stringify(ok.data));

  const got = await j('GET', `/jobs/${jobId}`);
  check('查询状态 done', got.data?.status === 'done');
  check('result_url 指向 /files/', String(got.data?.result_url || '').startsWith('/files/'));

  const img = await fetch(BASE + got.data.result_url, { headers: H });
  const buf = Buffer.from(await img.arrayBuffer());
  check('图片可下载', img.status === 200 && buf.subarray(0, 4).toString('hex') === '89504e47');

  console.log('\n== 6. 取消 ==');
  const c1 = await j('POST', '/jobs', { prompt: '可取消的任务' });
  const c2 = await j('POST', `/jobs/${c1.data.job_id}/cancel`);
  check('queued 可取消', c2.status === 200 && c2.data.status === 'canceled');
  const c3 = await j('POST', `/jobs/${c1.data.job_id}/cancel`);
  check('重复取消返回 409', c3.status === 409);

  console.log('\n== 7. 可重试失败回到队列 ==');
  const rf = await j('POST', '/jobs', { prompt: '会失败一次的任务' });
  const rfClaim = await j('GET', '/jobs/next?wait=2&worker_id=w2');
  check('领取到重试任务', rfClaim.data?.job?.id === rf.data.job_id);
  await j('POST', `/jobs/${rf.data.job_id}/result`, {
    worker_id: 'w2', ok: false, retryable: true, error_code: 'upstream_5xx', error_message: '模拟失败',
  });
  const rfState = await j('GET', `/jobs/${rf.data.job_id}`);
  check('状态回到 queued', rfState.data?.status === 'queued', JSON.stringify(rfState.data));
  check('带 next_retry_at', Boolean(rfState.data?.next_retry_at));

  console.log('\n== 8. 重试耗尽进死信 ==');
  const d1 = await j('POST', '/jobs', { prompt: '必然失败的任务', max_attempts: 1 });
  const dClaim = await j('GET', '/jobs/next?wait=2&worker_id=w3');
  check('领取死亡任务', dClaim.data?.job?.id === d1.data.job_id);
  await j('POST', `/jobs/${d1.data.job_id}/result`, {
    worker_id: 'w3', ok: false, retryable: true, error_code: 'boom',
  });
  const dState = await j('GET', `/jobs/${d1.data.job_id}`);
  check('max_attempts=1 直接 dead', dState.data?.status === 'dead', JSON.stringify(dState.data));

  console.log('\n== 9. 暂停开关 ==');
  await j('POST', '/admin/pause', { paused: true, reason: 'quota' });
  const paused = await j('POST', '/jobs', { prompt: '暂停期间的任务' });
  check('暂停时提交返回 503', paused.status === 503, JSON.stringify(paused.data));
  await j('POST', '/admin/pause', { paused: false });

  console.log('\n== 10. 统计 ==');
  const st = await j('GET', '/stats');
  check('stats 返回数字', typeof st.data?.queued === 'number' && typeof st.data?.done === 'number');
  console.log('  stats =', JSON.stringify(st.data));

  console.log('\n== 11. 事件日志 ==');
  const logFile = path.join(TMP, 'logs', 'events.jsonl');
  const lines = fs.readFileSync(logFile, 'utf8').trim().split('\n');
  check('JSONL 有记录', lines.length > 5);
  const types = new Set(lines.map((l) => JSON.parse(l).type));
  check('包含 claimed/done', types.has('job.claimed') && types.has('job.done'));
} catch (e) {
  fail++;
  console.error('\n测试异常:', e);
} finally {
  child.kill('SIGTERM');
  await sleep(300);
  fs.rmSync(TMP, { recursive: true, force: true });
}

console.log(`\n===== 结果: ${pass} 通过, ${fail} 失败 =====`);
process.exit(fail === 0 ? 0 : 1);
