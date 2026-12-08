#!/usr/bin/env node
/**
 * 契约漂移检查：比对 openapi.json 与 server.js 的真实行为。
 *
 *   node scripts/check-openapi.mjs
 *
 * 退出码 0 = 一致；非 0 = 发现漂移。
 *
 * 这不是单元测试，是**文档一致性 lint**：OpenAPI 是手工维护的，
 * 一旦改了 publicView / 路由 / 校验却忘了同步 openapi.json，这里就会红。
 *
 * 检查三件事：
 *   1. 文档里每个 path+method 都真实存在（不是 no_route）；
 *   2. 真实任务响应的字段集 == Job schema 的字段集；
 *   3. 文档里声明的可写字段，服务器都真的接受并回显。
 *
 * 注意：本脚本读的是 `publicView` 的**运行时**输出，所以它抓的是
 * 「文档与代码不一致」，而不是「文档写得对不对」。
 */

import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';

const SPEC_PATH = new URL('../openapi.json', import.meta.url);
const SERVER_PATH = new URL('../server.js', import.meta.url).pathname;

const SPEC = JSON.parse(fs.readFileSync(SPEC_PATH, 'utf8'));
const TOKEN = 'oa-check-' + Math.random().toString(36).slice(2);
const PORT = 19000 + Math.floor(Math.random() * 900);
const BASE = `http://127.0.0.1:${PORT}`;
const TMP = fs.mkdtempSync(path.join(os.tmpdir(), 'miq-oa-'));
const H = { authorization: `Bearer ${TOKEN}`, 'content-type': 'application/json' };

/** 已接受但不回显的字段：写进任务但不进 publicView（当前已知缺口，不算漂移） */
const NOT_ECHOED = new Set(['idempotency_key']);

let fail = 0;
const pass = (m) => console.log(`  ✅ ${m}`);
const bad = (m) => { fail += 1; console.log(`  ❌ ${m}`); };

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

const child = spawn(process.execPath, [SERVER_PATH], {
  env: {
    ...process.env,
    PORT: String(PORT),
    HOST: '127.0.0.1',
    QUEUE_TOKEN: TOKEN,
    DATA_DIR: path.join(TMP, 'public'),
    LOG_DIR: path.join(TMP, 'logs'),
  },
  stdio: ['ignore', 'pipe', 'pipe'],
});
child.stdout.on('data', () => {});
child.stderr.on('data', (d) => process.stderr.write('[server] ' + d));

async function waitUp() {
  for (let i = 0; i < 50; i++) {
    try {
      if ((await fetch(`${BASE}/health`)).ok) return;
    } catch { /* 还没起来 */ }
    await sleep(200);
  }
  throw new Error('server 没起来');
}

async function call(method, p, body) {
  const r = await fetch(BASE + p, {
    method, headers: H, body: body === undefined ? undefined : JSON.stringify(body),
  });
  const text = await r.text();
  let data = null;
  try { data = text ? JSON.parse(text) : null; } catch { data = text; }
  return { status: r.status, data };
}

const diff = (a, b) => a.filter((x) => !b.includes(x));

try {
  await waitUp();

  // ---------------------------------------------------------------- 1. 路由覆盖
  console.log('\n== 1. 文档里的每个 path+method 都真实存在 ==');
  const FAKE_ID = '00000000-0000-4000-8000-000000000000';
  const fill = (p) => p.replace('{jobId}', FAKE_ID).replace('{name}', 'none.png');
  // 只为「能走到路由」造最小请求体；内容是否合法不影响本项检查
  const bodies = {
    'POST /jobs': { prompt: '路由探针' },
    'POST /jobs/{jobId}/heartbeat': { worker_id: 'probe' },
    'POST /jobs/{jobId}/result': { worker_id: 'probe', ok: true, result_path: '/tmp/probe.png' },
    'POST /admin/pause': { paused: false },
  };

  for (const [p, item] of Object.entries(SPEC.paths)) {
    for (const [method, op] of Object.entries(item)) {
      const upper = method.toUpperCase();
      const target = fill(p);
      const r = await call(upper, target, bodies[`${upper} ${p}`]);
      const code = r.data?.error?.code;
      if (code === 'no_route') {
        bad(`${upper} ${p} 在文档里但没有实现（${op.operationId}）`);
      } else {
        pass(`${upper} ${p} → ${r.status}${code ? ` ${code}` : ''}`);
      }
    }
  }

  // ---------------------------------------------------------------- 2. 响应字段集
  console.log('\n== 2. 真实任务响应的字段集 == Job schema 字段集 ==');
  const specKeys = Object.keys(SPEC.components.schemas.Job.properties);

  const probes = {
    generate: { job_type: 'generate', prompt: '字段集探针' },
    edit: { job_type: 'edit', edit_prompt: '把背景换成海边', parent_job_id: FAKE_ID },
  };
  for (const [label, body] of Object.entries(probes)) {
    const created = await call('POST', '/jobs', body);
    const got = await call('GET', `/jobs/${created.data?.job_id}`);
    const realKeys = Object.keys(got.data ?? {});
    const missing = diff(specKeys, realKeys); // 文档有、实现没有
    const extra = diff(realKeys, specKeys);   // 实现有、文档没有
    if (missing.length) bad(`${label}: 文档声明但响应里没有 → ${missing.join(', ')}`);
    if (extra.length) bad(`${label}: 响应里有但文档没写 → ${extra.join(', ')}`);
    if (!missing.length && !extra.length) pass(`${label}: ${realKeys.length} 个字段完全一致`);
  }

  // ---------------------------------------------------------------- 3. 可写字段回显
  console.log('\n== 3. 文档声明的可写字段都被接受并回显 ==');
  const writable = Object.keys(SPEC.components.schemas.CreateJobRequest.properties)
    .filter((k) => !NOT_ECHOED.has(k));

  // generate 与 edit 的互斥字段不同，分两组验证
  const writableGenerate = writable.filter((k) => !['edit_prompt', 'parent_job_id'].includes(k));
  const writableEdit = writable.filter((k) => k !== 'prompt');

  const samples = {
    job_type: 'generate', prompt: '回显探针', negative_prompt: '不要水印',
    width: 1024, height: 1536, params: { output_format: 'png' }, priority: 5, max_attempts: 2,
  };

  const cases = [
    ['generate', writableGenerate, { ...samples, ref_image_url: 'https://oss/a.png' }],
    ['edit', writableEdit, {
      job_type: 'edit', edit_prompt: '换成黑上衣', source_image_url: 'https://oss/b.png',
      parent_job_id: FAKE_ID, preserve: '保持脸部不变', negative_prompt: '不要水印',
      width: 1024, height: 1536, params: { output_format: 'png' }, priority: 5, max_attempts: 2,
      ref_image_url: null,
    }],
  ];

  for (const [label, keys, body] of cases) {
    const created = await call('POST', '/jobs', body);
    if (created.status !== 201) { bad(`${label}: 提交失败 ${JSON.stringify(created.data)}`); continue; }
    const job = (await call('GET', `/jobs/${created.data.job_id}`)).data ?? {};

    const lost = keys.filter((k) => {
      const want = body[k];
      const got = job[k];
      if (want === undefined) return false;      // 没声明期望值，跳过
      return JSON.stringify(got) !== JSON.stringify(want);
    });
    if (lost.length) {
      bad(`${label}: 这些字段没按原值回显 → ${lost.map((k) => {
        const want = JSON.stringify(body[k]);
        const got = JSON.stringify(job[k]);
        return `${k}(写 ${want} 得 ${got})`;
      }).join(', ')}`);
    } else {
      pass(`${label}: ${keys.length} 个可写字段全部原值回显`);
    }
  }

  // ---------------------------------------------------------------- 4. 已知缺口提示
  for (const k of NOT_ECHOED) {
    if (SPEC.components.schemas.CreateJobRequest.properties[k]) {
      console.log(`\n  ℹ️  ${k} 被接受但不回显（已知缺口，已在 NOT_ECHOED 中豁免）`);
    }
  }
} catch (e) {
  fail += 1;
  console.error('\n检查异常:', e);
} finally {
  child.kill('SIGTERM');
  await sleep(300);
  fs.rmSync(TMP, { recursive: true, force: true });
}

console.log(`\n===== ${fail === 0 ? '契约一致' : `发现 ${fail} 处漂移`} =====`);
process.exit(fail === 0 ? 0 : 1);
